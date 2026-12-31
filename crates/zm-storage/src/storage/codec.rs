//! Per-series column encoding. Regular timestamps use only a first timestamp
//! and a stride. Values use integer operations on the raw IEEE-754 bits.
pub(super) mod miniblock;
pub(super) mod transfer;
use super::journal::{le_u32, le_u64};
use crate::{
    kernel,
    model::{Point, SampleRef, check_detail},
};
use anyhow::{Result, bail, ensure};

const IRREGULAR: u8 = 1;
const DETAIL: u8 = 2;
const CONSTANT: u8 = 4;
const STALE: u8 = 8;
const PACKED: u8 = 16;
const FIXED_DETAIL: u8 = 32;
const AFFINE: u8 = 64;
const SCALED_DOD: u8 = 128;
const MAX_BLOCK_POINTS: usize = 1_000_000;

const POW10: [f64; 10] = [1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9];
const MAX_SCALED: f64 = 4_503_599_627_370_495.0; // (1i64 << 52) - 1
const NEG_ZERO_BITS: u64 = 0x8000_0000_0000_0000;
const EXP_INF_MASK: u64 = 0x7ff0_0000_0000_0000;
const SCALED_ORDER2: u8 = 0x10;

#[inline]
fn zigzag_encode(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

#[inline]
fn zigzag_decode(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

#[inline]
fn varint_len(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 128 {
        v >>= 7;
        n += 1;
    }
    n
}

#[inline]
fn read_var_fast(s: &mut &[u8]) -> Result<u64> {
    let Some((&b, tail)) = s.split_first() else {
        bail!("truncated integer")
    };
    if b < 128 {
        *s = tail;
        return Ok(b as u64);
    }
    read_var(s)
}

#[inline]
fn scale_word(bits: u64, k: usize) -> Option<i64> {
    if bits == NEG_ZERO_BITS || (bits & EXP_INF_MASK) == EXP_INF_MASK {
        return None;
    }
    let v = f64::from_bits(bits);
    let p = POW10[k];
    let s = (v * p).round();
    if !s.is_finite() || s.abs() > MAX_SCALED {
        return None;
    }
    let si = s as i64;
    let reconstructed = if k == 0 { si as f64 } else { (si as f64) / p };
    (reconstructed.to_bits() == bits).then_some(si)
}

/// General lossless decimal-scaled integer delta / delta-of-delta encoder.
/// Requires exact bit-for-bit IEEE-754 roundtrip `(scaled as f64 / 10^k).to_bits() == raw_bits`
/// on every sample; rejects `-0.0`, `NaN`, `StaleNaN`, `±Inf`, and non-decimal binary floats.
fn try_encode_scaled_dod(words: &[u64], max_bytes: usize, out: &mut Vec<u8>) -> bool {
    if words.len() < 4 {
        return false;
    }
    let mut k = 0usize;
    for &bits in words {
        if bits == NEG_ZERO_BITS || (bits & EXP_INF_MASK) == EXP_INF_MASK {
            return false;
        }
        while k < POW10.len() && scale_word(bits, k).is_none() {
            k += 1;
        }
        if k == POW10.len() {
            return false;
        }
    }

    let mut scaled = Vec::with_capacity(words.len());
    let mut order1_bytes = 0usize;
    let mut order2_bytes = 0usize;
    let mut prev = 0i64;
    let mut prev_d1 = 0i64;
    for (i, &bits) in words.iter().enumerate() {
        let Some(si) = scale_word(bits, k) else {
            return false;
        };
        scaled.push(si);
        if i == 0 {
            let b = varint_len(zigzag_encode(si));
            order1_bytes += b;
            order2_bytes += b;
        } else {
            let d1 = si.wrapping_sub(prev);
            let b1 = varint_len(zigzag_encode(d1));
            order1_bytes += b1;
            if i == 1 {
                order2_bytes += b1;
            } else {
                let d2 = d1.wrapping_sub(prev_d1);
                order2_bytes += varint_len(zigzag_encode(d2));
            }
            prev_d1 = d1;
        }
        prev = si;
    }

    let use_order2 = scaled.len() >= 3 && order2_bytes < order1_bytes;
    let payload_bytes = 1 + if use_order2 {
        order2_bytes
    } else {
        order1_bytes
    };
    if payload_bytes >= max_bytes {
        return false;
    }

    out.reserve(payload_bytes);
    let mode = (k as u8) | if use_order2 { SCALED_ORDER2 } else { 0 };
    out.push(mode);
    varint(out, zigzag_encode(scaled[0]));
    if use_order2 {
        let mut prev_d = scaled[1].wrapping_sub(scaled[0]);
        varint(out, zigzag_encode(prev_d));
        for i in 2..scaled.len() {
            let d = scaled[i].wrapping_sub(scaled[i - 1]);
            let dd = d.wrapping_sub(prev_d);
            varint(out, zigzag_encode(dd));
            prev_d = d;
        }
    } else {
        for i in 1..scaled.len() {
            let d = scaled[i].wrapping_sub(scaled[i - 1]);
            varint(out, zigzag_encode(d));
        }
    }
    true
}

fn decode_scaled_dod_words<'a>(
    mut data: &'a [u8],
    n: usize,
    out: &mut Vec<u64>,
) -> Result<&'a [u8]> {
    let (&mode, rest) = data
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("truncated scaled column"))?;
    data = rest;
    let k = (mode & 0x0f) as usize;
    let order2 = mode & SCALED_ORDER2 != 0;
    ensure!(
        k < POW10.len() && (mode & !(0x0f | SCALED_ORDER2)) == 0,
        "invalid scaled column mode"
    );
    let mut acc = zigzag_decode(read_var_fast(&mut data)?);
    out.clear();
    out.reserve(n);
    if k == 0 {
        out.push((acc as f64).to_bits());
        if n > 1 {
            if order2 {
                let mut delta = zigzag_decode(read_var_fast(&mut data)?);
                acc = acc.wrapping_add(delta);
                out.push((acc as f64).to_bits());
                for _ in 2..n {
                    let dd = zigzag_decode(read_var_fast(&mut data)?);
                    delta = delta.wrapping_add(dd);
                    acc = acc.wrapping_add(delta);
                    out.push((acc as f64).to_bits());
                }
            } else {
                for _ in 1..n {
                    let d1 = zigzag_decode(read_var_fast(&mut data)?);
                    acc = acc.wrapping_add(d1);
                    out.push((acc as f64).to_bits());
                }
            }
        }
    } else {
        let scale = POW10[k];
        out.push(((acc as f64) / scale).to_bits());
        if n > 1 {
            if order2 {
                let mut delta = zigzag_decode(read_var_fast(&mut data)?);
                acc = acc.wrapping_add(delta);
                out.push(((acc as f64) / scale).to_bits());
                for _ in 2..n {
                    let dd = zigzag_decode(read_var_fast(&mut data)?);
                    delta = delta.wrapping_add(dd);
                    acc = acc.wrapping_add(delta);
                    out.push(((acc as f64) / scale).to_bits());
                }
            } else {
                for _ in 1..n {
                    let d1 = zigzag_decode(read_var_fast(&mut data)?);
                    acc = acc.wrapping_add(d1);
                    out.push(((acc as f64) / scale).to_bits());
                }
            }
        }
    }
    Ok(data)
}

#[inline]
fn varint(dst: &mut Vec<u8>, mut v: u64) {
    while v >= 128 {
        dst.push((v as u8) | 128);
        v >>= 7;
    }
    dst.push(v as u8);
}
#[inline]
fn read_var(s: &mut &[u8]) -> Result<u64> {
    let mut v = 0u64;
    for i in 0..10 {
        let Some((&b, tail)) = s.split_first() else {
            bail!("truncated integer")
        };
        *s = tail;
        ensure!(i != 9 || b <= 1, "integer overflow");
        v |= ((b & 127) as u64) << (7 * i);
        if b & 128 == 0 {
            return Ok(v);
        }
    }
    bail!("oversized integer")
}

fn affine(input: &[SampleRef<'_>], out: &mut Vec<u8>, plain: bool) -> bool {
    let (first, base) = (input[0].ts, input[0].bits);
    let step = input.get(1).map_or(0, |p| p.ts.wrapping_sub(first) as u64);
    if input.len() >= 6 && step != 0 {
        let last = input.last().unwrap();
        let delta = input[1].bits.wrapping_sub(base);
        let steps = (input.len() - 1) as i128;
        // Exact endpoints bound the modular differences and exclude a
        // crossing of the stale sentinel. A cheap filter skips noisy series.
        if first as i128 + steps * step as i128 == last.ts as i128
            && base as i128 + steps * (delta as i64 as i128) == last.bits as i128
            && !(base.min(last.bits)..=base.max(last.bits)).contains(&kernel::STALE_BITS)
            && (plain || input.iter().all(|p| p.detail.is_empty()))
            && kernel::affine(input)
        {
            out.push(if delta == 0 { CONSTANT } else { AFFINE });
            varint(out, input.len() as u64);
            out.extend_from_slice(&first.to_le_bytes());
            varint(out, step);
            out.extend_from_slice(&base.to_le_bytes());
            if delta != 0 {
                out.extend_from_slice(&delta.to_le_bytes());
            }
            return true;
        }
    }
    false
}

/// The segment builder already counted detail bytes. For a plain regular
/// prefix, time validation also proves that column_cut cannot split it.
pub(super) fn try_regular(
    input: &[SampleRef<'_>],
    out: &mut Vec<u8>,
    words: &mut Vec<u64>,
) -> bool {
    debug_assert!(input.iter().all(|p| p.detail.is_empty()));
    if affine(input, out, true) {
        return true;
    }
    let Some(mask) = kernel::write::regular(input, words) else {
        return false;
    };
    encode_body(input, out, words, mask, 0, true);
    true
}

pub fn encode(input: &[SampleRef<'_>], out: &mut Vec<u8>, words: &mut Vec<u64>) -> Result<()> {
    ensure!(
        !input.is_empty() && input.len() <= MAX_BLOCK_POINTS,
        "invalid block length"
    );
    if affine(input, out, false) {
        return Ok(());
    }
    let step = input
        .get(1)
        .map_or(0, |p| p.ts.wrapping_sub(input[0].ts) as u64);
    let mut flags = 0;
    let mut fixed_detail = true;
    words.clear();
    for (i, p) in input.iter().enumerate() {
        if !p.detail.is_empty() {
            flags |= DETAIL;
        }
        fixed_detail &= p.detail.len() == input[0].detail.len();
        if i != 0 {
            let prev = input[i - 1].ts;
            ensure!(p.ts > prev, "non-increasing timestamps in block");
            if p.ts.wrapping_sub(prev) as u64 != step {
                flags |= IRREGULAR
            }
        }
        words.push(p.bits);
    }
    let mask = kernel::variation(words);
    encode_body(input, out, words, mask, flags, fixed_detail);
    Ok(())
}

fn encode_body(
    input: &[SampleRef<'_>],
    out: &mut Vec<u8>,
    words: &[u64],
    mask: u64,
    mut flags: u8,
    fixed_detail: bool,
) {
    let (first, base) = (input[0].ts, input[0].bits);
    let step = input.get(1).map_or(0, |p| p.ts.wrapping_sub(first) as u64);
    let offset = mask.trailing_zeros() as usize / 8;
    let width = (8 - mask.leading_zeros() as usize / 8).saturating_sub(offset);
    if mask == 0 {
        flags |= CONSTANT;
    }
    if flags & IRREGULAR == 0 && fixed_detail && width <= 4 {
        if width != 0 {
            flags |= PACKED;
        }
        if flags & DETAIL != 0 {
            flags |= FIXED_DETAIL;
        }
    }
    // Any invariant bit that differs from StaleNaN excludes it for the
    // whole column, without a second scan of ordinary numeric values.
    if (base ^ kernel::STALE_BITS) & !mask == 0 && kernel::first_stale(words).is_some() {
        flags |= STALE
    }
    // Try bit-exact lossless decimal-scaled integer delta-of-delta for non-constant,
    // non-PACKED columns (preserving zero-decode seekable PACKED SIMD kernels while
    // crushing width > 4 fractional floats and irregular decimal series vs raw XOR).
    let try_scaled = flags & (CONSTANT | PACKED | STALE) == 0;
    let scaled_max_bytes = words.len() * 6;
    let flags_pos = out.len();
    out.push(flags);
    varint(out, input.len() as u64);
    out.extend_from_slice(&first.to_le_bytes());
    if flags & IRREGULAR != 0 {
        kernel::codec::sample_ts_delta(input, out);
    } else if input.len() > 1 {
        varint(out, step)
    }
    out.extend_from_slice(&base.to_le_bytes());
    let mut encoded_scaled = false;
    if try_scaled && try_encode_scaled_dod(words, scaled_max_bytes, out) {
        flags = (flags & !(PACKED | FIXED_DETAIL)) | SCALED_DOD;
        out[flags_pos] = flags;
        encoded_scaled = true;
    }
    if !encoded_scaled {
        if flags & PACKED != 0 {
            // Deltas against a shared base, so a time slice can seek directly
            // to its first value instead of replaying every preceding XOR.
            out.push(((offset << 4) | width) as u8);
            kernel::pack(out, &words[1..], base, offset, width);
        } else if flags & CONSTANT == 0 {
            kernel::codec::xor_delta_encode(words, out);
        }
    }
    if flags & FIXED_DETAIL != 0 {
        varint(out, input[0].detail.len() as u64);
        for p in input {
            out.extend_from_slice(p.detail);
        }
    } else if flags & DETAIL != 0 {
        for p in input {
            varint(out, p.detail.len() as u64);
            out.extend_from_slice(p.detail);
        }
    }
}

pub fn decode(data: &[u8], lo: i64, hi: i64, out: &mut Vec<Point>) -> Result<()> {
    decode_selected(data, lo, hi, out, false)
}

pub(super) fn plain(data: &[u8]) -> bool {
    data.first().is_some_and(|flags| flags & DETAIL == 0)
}

pub(super) trait Value: Sized {
    fn pair(ts: i64, bits: u64) -> Self;
    fn set_detail(&mut self, data: &[u8]) -> Result<()>;
    fn series(out: &mut Vec<Self>, first: [u64; 2], slope: [u64; 2], count: usize);
    fn packed(out: &mut Vec<Self>, column: kernel::Packed<'_>) {
        column.append_with(out, |[ts, bits]| Self::pair(ts as i64, bits));
    }
}

impl Value for Point {
    #[inline]
    fn pair(ts: i64, bits: u64) -> Self {
        Self {
            ts,
            bits,
            detail: Box::default(),
        }
    }
    #[inline]
    fn set_detail(&mut self, data: &[u8]) -> Result<()> {
        check_detail(data)?;
        self.detail = data.into();
        Ok(())
    }
    fn series(out: &mut Vec<Self>, first: [u64; 2], slope: [u64; 2], count: usize) {
        out.extend((0..count as u64).map(|i| {
            Self::pair(
                first[0].wrapping_add(i.wrapping_mul(slope[0])) as i64,
                first[1].wrapping_add(i.wrapping_mul(slope[1])),
            )
        }));
    }
}

impl Value for [u64; 2] {
    #[inline]
    fn pair(ts: i64, bits: u64) -> Self {
        [ts as u64, bits]
    }
    fn set_detail(&mut self, _: &[u8]) -> Result<()> {
        bail!("unexpected sample detail in plain column")
    }
    #[inline]
    fn series(out: &mut Vec<Self>, first: [u64; 2], slope: [u64; 2], count: usize) {
        kernel::expand(out, first, slope, count);
    }
    fn packed(out: &mut Vec<Self>, column: kernel::Packed<'_>) {
        column.append(out);
    }
}

impl Value for u64 {
    fn pair(_: i64, bits: u64) -> Self {
        bits
    }
    fn set_detail(&mut self, _: &[u8]) -> Result<()> {
        bail!("unexpected sample detail in value column")
    }
    fn series(out: &mut Vec<Self>, first: [u64; 2], slope: [u64; 2], count: usize) {
        out.extend((0..count as u64).map(|i| first[1].wrapping_add(i.wrapping_mul(slope[1]))));
    }
    fn packed(out: &mut Vec<Self>, column: kernel::Packed<'_>) {
        column.append_values(out);
    }
}

struct Header<'a> {
    flags: u8,
    n: usize,
    first: i64,
    stride: u64,
    stamps: &'a [u8],
    times: Vec<i64>,
    data: &'a [u8],
}

fn parse_prefix(mut data: &[u8]) -> Result<(u8, usize, i64, &[u8])> {
    ensure!(!data.is_empty(), "empty encoded block");
    let flags = data[0];
    data = &data[1..];
    let n = read_var(&mut data)? as usize;
    ensure!(
        n > 0 && n <= MAX_BLOCK_POINTS && data.len() >= 16,
        "invalid block header"
    );
    let first = le_u64(data) as i64;
    Ok((flags, n, first, &data[8..]))
}

#[inline]
fn validate_stride(first: i64, n: usize, stride: u64) -> Result<i64> {
    ensure!(stride != 0, "invalid timestamp stride");
    let last = first as i128 + (n - 1) as i128 * stride as i128;
    ensure!(last <= i64::MAX as i128, "invalid timestamp stride");
    Ok(last as i64)
}

#[inline]
fn regular_bounds(
    first: i64,
    stride: u64,
    n: usize,
    lo: i64,
    hi: i64,
    last_only: bool,
) -> (usize, usize) {
    let mut begin = if lo <= first {
        0
    } else if stride == 0 {
        n
    } else {
        (lo.wrapping_sub(first) as u64).div_ceil(stride) as usize
    };
    let end = (hi.wrapping_sub(first) as u64)
        .checked_div(stride)
        .map_or(1, |i| (i.saturating_add(1) as usize).min(n));
    if last_only {
        begin = begin.max(end.saturating_sub(1));
    }
    (begin, end)
}

fn header(data: &[u8], lo: i64, hi: i64) -> Result<Option<Header<'_>>> {
    if lo > hi {
        return Ok(None);
    }
    let (flags, n, first, mut data) = parse_prefix(data)?;
    if first > hi {
        return Ok(None);
    }
    let stamps = data;
    let mut stride = 0;
    let mut times = Vec::new();
    if flags & IRREGULAR != 0 {
        if n >= 33 {
            times = vec![0i64; n];
            times[0] = first;
            let consumed = kernel::codec::ts_delta_decode(data, first, &mut times[1..])?;
            data = &data[consumed..];
            if *times.last().unwrap() < lo {
                return Ok(None);
            }
        } else {
            for _ in 1..n {
                read_var(&mut data)?;
            }
        }
    } else if n > 1 {
        stride = read_var(&mut data)?;
        let last = validate_stride(first, n, stride)?;
        if last < lo {
            return Ok(None);
        }
    }
    Ok(Some(Header {
        flags,
        n,
        first,
        stride,
        stamps,
        times,
        data,
    }))
}

pub(super) struct Regular<'a> {
    pub first: i64,
    pub stride: i64,
    pub packed: Option<kernel::Packed<'a>>,
}

fn bit_window(data: &mut &[u8]) -> Result<(usize, usize)> {
    let (&d, rest) = data
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("missing bit window"))?;
    *data = rest;
    let (offset, width) = ((d >> 4) as usize, (d & 15) as usize);
    ensure!(
        (1..=4).contains(&width) && offset + width <= 8,
        "invalid packed width"
    );
    Ok((offset, width))
}

/// Leave a seekable XOR column compressed. Other encodings produce words
/// directly, with no timestamp array.
pub(super) fn regular_values<'a>(
    data: &'a [u8],
    out: &mut Vec<u64>,
) -> Result<Option<Regular<'a>>> {
    if data.first().is_none_or(|f| f & (IRREGULAR | DETAIL) != 0) {
        return Ok(None);
    }
    let Some(h) = header(data, i64::MIN, i64::MAX)? else {
        return Ok(None);
    };
    if (h.n - 1) as u128 * h.stride as u128 > i64::MAX as u128 {
        return Ok(None);
    }
    let mut grid = Regular {
        first: h.first,
        stride: h.stride.max(1) as i64,
        packed: None,
    };
    out.clear();
    if h.flags == PACKED && h.n >= 128 {
        ensure!(h.data.len() >= 8, "truncated sample bits");
        let base = le_u64(h.data);
        let mut data = &h.data[8..];
        let (offset, width) = bit_window(&mut data)?;
        ensure!(
            data.len() == (h.n - 1) * width,
            "invalid packed column length"
        );
        let col = kernel::Packed {
            first: (grid.first + grid.stride) as u64,
            step: grid.stride as u64,
            base,
            offset,
            width,
            data,
        };
        grid.packed = Some(col);
    } else {
        out.reserve(h.n);
        decode_body(h, i64::MIN, i64::MAX, out, false)?;
    }
    Ok(Some(grid))
}

pub(super) fn decode_selected<T: Value>(
    data: &[u8],
    lo: i64,
    hi: i64,
    out: &mut Vec<T>,
    last_only: bool,
) -> Result<()> {
    let Some(h) = header(data, lo, hi)? else {
        return Ok(());
    };
    decode_body(h, lo, hi, out, last_only)
}

/// Compact timestamp-only summary for one encoded column in an immutable page.
#[cfg(test)]
pub(super) enum StampSpan {
    Regular { first: i64, stride: u64, len: u32 },
    Irregular(Box<[i64]>),
}

#[cfg(test)]
impl StampSpan {
    #[inline]
    pub(super) fn has_point_in(&self, lo: i64, hi: i64) -> bool {
        if lo > hi {
            return false;
        }
        match self {
            Self::Regular { first, stride, len } => {
                let len = *len as usize;
                if len == 0 || hi < *first {
                    return false;
                }
                if lo <= *first {
                    return true;
                }
                if len == 1 {
                    return false;
                }
                let last = *first as i128 + (*stride as i128) * (len - 1) as i128;
                if (lo as i128) > last {
                    return false;
                }
                let delta = (lo as i128 - *first as i128) as u128;
                let i = delta.div_ceil(*stride as u128);
                let ts = *first as i128 + (i as i128) * (*stride as i128);
                ts <= hi as i128
            }
            Self::Irregular(times) => {
                if times.is_empty() || hi < times[0] || lo > times[times.len() - 1] {
                    return false;
                }
                if lo <= times[0] {
                    return true;
                }
                let pos = times.partition_point(|&t| t < lo);
                pos < times.len() && times[pos] <= hi
            }
        }
    }
}

/// Extract only the timestamps from an encoded column (skips all float/XOR/detail decoding).
#[cfg(test)]
pub(super) fn read_stamps(data: &[u8]) -> Result<StampSpan> {
    let (flags, n, first, mut data) = parse_prefix(data)?;
    if flags & IRREGULAR == 0 {
        let stride = if n > 1 {
            let s = read_var(&mut data)?;
            validate_stride(first, n, s)?;
            s
        } else {
            0
        };
        return Ok(StampSpan::Regular {
            first,
            stride,
            len: n as u32,
        });
    }
    let mut times = vec![0i64; n];
    times[0] = first;
    let _ = kernel::codec::ts_delta_decode(data, first, &mut times[1..])?;
    Ok(StampSpan::Irregular(times.into_boxed_slice()))
}

/// Zero-allocation check for at least one sample in `[lo, hi]` without decoding values/details.
pub(super) fn has_point_in(data: &[u8], lo: i64, hi: i64) -> Result<bool> {
    if lo > hi {
        return Ok(false);
    }
    let (flags, n, first, mut data) = parse_prefix(data)?;
    if first > hi {
        return Ok(false);
    }
    if first >= lo {
        return Ok(true);
    }
    if n == 1 {
        return Ok(false);
    }
    if flags & IRREGULAR == 0 {
        let stride = read_var(&mut data)?;
        validate_stride(first, n, stride)?;
        let delta = (lo as i128 - first as i128) as u128;
        let i = delta.div_ceil(stride as u128);
        if i >= n as u128 {
            return Ok(false);
        }
        let ts = first as i128 + (i as i128) * (stride as i128);
        return Ok(ts <= hi as i128);
    }
    let mut ts = first;
    let mut rem = n - 1;
    if rem >= 32 {
        let mut buf = [0i64; 64];
        while rem > 0 {
            let k = rem.min(buf.len());
            let consumed = kernel::codec::ts_delta_decode(data, ts, &mut buf[..k])?;
            data = &data[consumed..];
            ts = buf[k - 1];
            if ts >= lo {
                let pos = buf[..k].partition_point(|&t| t < lo);
                return Ok(buf[pos] <= hi);
            }
            rem -= k;
        }
        return Ok(false);
    }
    for _ in 0..rem {
        let delta = read_var(&mut data)?;
        let next = ts.wrapping_add(delta as i64);
        ensure!(next > ts, "invalid timestamp delta");
        ts = next;
        if ts >= lo {
            return Ok(ts <= hi);
        }
    }
    Ok(false)
}

fn decode_body<T: Value>(
    h: Header<'_>,
    lo: i64,
    hi: i64,
    out: &mut Vec<T>,
    last_only: bool,
) -> Result<()> {
    let Header {
        flags,
        n,
        first,
        stride,
        mut stamps,
        times,
        mut data,
    } = h;
    ensure!(data.len() >= 8, "truncated sample bits");
    let mut bits = le_u64(data);
    data = &data[8..];
    if flags & SCALED_DOD != 0 {
        ensure!(
            flags & (CONSTANT | PACKED | AFFINE | FIXED_DETAIL) == 0,
            "invalid scaled column flags"
        );
        let mut decoded = Vec::new();
        data = decode_scaled_dod_words(data, n, &mut decoded)?;
        ensure!(decoded[0] == bits, "scaled column base mismatch");
        let start = out.len();
        let mut skip = 0usize;
        if flags & IRREGULAR == 0 {
            if n > 1 {
                validate_stride(first, n, stride)?;
            }
            let (begin, end) = regular_bounds(first, stride, n, lo, hi, last_only);
            skip = begin;
            if begin < end {
                out.reserve(end - begin);
                for (i, &word) in decoded.iter().enumerate().take(end).skip(begin) {
                    let ts_i = first.wrapping_add(stride.wrapping_mul(i as u64) as i64);
                    out.push(T::pair(ts_i, word));
                }
            }
        } else if !times.is_empty() {
            let mut begin = times.partition_point(|&t| t < lo);
            let end = times.partition_point(|&t| t <= hi);
            if last_only && begin < end {
                begin = end - 1;
            }
            skip = begin;
            if begin < end {
                out.reserve(end - begin);
                for i in begin..end {
                    out.push(T::pair(times[i], decoded[i]));
                }
            }
        } else {
            let mut ts = first;
            for (i, &word) in decoded.iter().enumerate() {
                if i != 0 {
                    let delta = read_var(&mut stamps)?;
                    let next = ts.wrapping_add(delta as i64);
                    ensure!(next > ts, "invalid timestamp delta");
                    ts = next;
                }
                if ts < lo {
                    skip += 1;
                } else if ts <= hi {
                    if last_only {
                        out.truncate(start);
                        skip = i;
                    }
                    out.push(T::pair(ts, word));
                }
            }
        }
        if flags & DETAIL != 0 {
            for i in 0..n {
                let len = read_var(&mut data)? as usize;
                ensure!(data.len() >= len, "truncated sample detail");
                if i >= skip && start + (i - skip) < out.len() {
                    out[start + i - skip].set_detail(&data[..len])?;
                }
                data = &data[len..];
            }
        }
        ensure!(data.is_empty(), "trailing column bytes");
        return Ok(());
    }
    if flags == AFFINE || flags & (PACKED | FIXED_DETAIL) != 0 || flags & !STALE == CONSTANT {
        let (mut begin, end) = regular_bounds(first, stride, n, lo, hi, last_only);
        if flags == AFFINE || flags & !STALE == CONSTANT {
            let delta = if flags == AFFINE {
                ensure!(n >= 2 && data.len() == 8, "invalid affine column");
                le_u64(data)
            } else {
                ensure!(data.is_empty(), "trailing constant data");
                0
            };
            let ts = (first as u64).wrapping_add(stride.wrapping_mul(begin as u64));
            let value = bits.wrapping_add(delta.wrapping_mul(begin as u64));
            T::series(out, [ts, value], [stride, delta], end.saturating_sub(begin));
            return Ok(());
        }
        ensure!(
            flags & IRREGULAR == 0
                && (flags & PACKED == 0) != (flags & CONSTANT == 0)
                && (flags & FIXED_DETAIL == 0) == (flags & DETAIL == 0),
            "invalid packed column"
        );
        let (offset, width) = if flags & PACKED != 0 {
            bit_window(&mut data)?
        } else {
            (0, 0)
        };
        let (values, mut details) = data
            .split_at_checked((n - 1) * width)
            .ok_or_else(|| anyhow::anyhow!("truncated packed column"))?;
        let bytes = if flags & FIXED_DETAIL != 0 {
            usize::try_from(read_var(&mut details)?)?
        } else {
            0
        };
        ensure!(
            bytes.checked_mul(n) == Some(details.len()),
            "truncated fixed sample details"
        );
        out.reserve(end.saturating_sub(begin));
        if bytes == 0 && width != 0 && begin < end {
            if begin == 0 {
                out.push(T::pair(first, bits));
                begin = 1;
            }
            T::packed(
                out,
                kernel::Packed {
                    first: (first as u64).wrapping_add(stride.wrapping_mul(begin as u64)),
                    step: stride,
                    base: bits,
                    offset,
                    width,
                    data: &values[(begin - 1) * width..(end - 1) * width],
                },
            );
            return Ok(());
        }
        for i in begin..end {
            let mut word = bits;
            if i > 0 && width != 0 {
                let mut change = [0; 8];
                change[offset..offset + width].copy_from_slice(&values[(i - 1) * width..i * width]);
                word ^= u64::from_le_bytes(change);
            }
            let detail = &details[i * bytes..(i + 1) * bytes];
            let mut point = T::pair(first.wrapping_add((stride * i as u64) as i64), word);
            if !detail.is_empty() {
                point.set_detail(detail)?;
            }
            out.push(point);
        }
        return Ok(());
    }
    if flags & (IRREGULAR | CONSTANT | DETAIL) == 0 && n >= 17 && kernel::enabled() {
        let last_ts = validate_stride(first, n, stride)?;
        let mut decoded = vec![0u64; n - 1];
        let consumed = kernel::codec::xor_delta_decode(data, bits, &mut decoded)?;
        ensure!(consumed == data.len(), "trailing column bytes");
        if hi >= first && lo <= last_ts {
            let (begin, end) = regular_bounds(first, stride, n, lo, hi, last_only);
            if begin < end {
                out.reserve(end - begin);
                for i in begin..end {
                    let ts_i = first.wrapping_add(stride.wrapping_mul(i as u64) as i64);
                    let word = if i == 0 { bits } else { decoded[i - 1] };
                    out.push(T::pair(ts_i, word));
                }
            }
        }
        return Ok(());
    }
    if flags & (CONSTANT | DETAIL) == 0 && !times.is_empty() {
        let mut decoded = vec![0u64; n - 1];
        let consumed = kernel::codec::xor_delta_decode(data, bits, &mut decoded)?;
        ensure!(consumed == data.len(), "trailing column bytes");
        let mut begin = times.partition_point(|&t| t < lo);
        let end = times.partition_point(|&t| t <= hi);
        if last_only && begin < end {
            begin = end - 1;
        }
        if begin < end {
            out.reserve(end - begin);
            for i in begin..end {
                let word = if i == 0 { bits } else { decoded[i - 1] };
                out.push(T::pair(times[i], word));
            }
        }
        return Ok(());
    }
    let mut ts = first;
    let start = out.len();
    let mut skip = 0;
    for i in 0..n {
        if i != 0 {
            if !times.is_empty() {
                ts = times[i];
            } else {
                let delta = if flags & IRREGULAR != 0 {
                    read_var(&mut stamps)?
                } else {
                    stride
                };
                let next = ts.wrapping_add(delta as i64);
                ensure!(next > ts, "invalid timestamp delta");
                ts = next;
            }
            if flags & CONSTANT == 0 {
                let Some((&desc, rest)) = data.split_first() else {
                    bail!("truncated value column")
                };
                data = rest;
                if desc != 0 {
                    let offset = (desc >> 4) as usize;
                    let width = (desc & 15) as usize;
                    ensure!(
                        width > 0 && width + offset <= 8 && data.len() >= width,
                        "invalid XOR window"
                    );
                    let mut bytes = [0; 8];
                    bytes[offset..offset + width].copy_from_slice(&data[..width]);
                    bits ^= u64::from_le_bytes(bytes);
                    data = &data[width..];
                }
            }
        }
        if ts < lo {
            skip += 1;
        } else if ts <= hi {
            if last_only {
                out.truncate(start);
                skip = i;
            }
            out.push(T::pair(ts, bits));
        }
    }
    if flags & DETAIL != 0 {
        for i in 0..n {
            let len = read_var(&mut data)? as usize;
            ensure!(data.len() >= len, "truncated sample detail");
            if i >= skip && start + (i - skip) < out.len() {
                out[start + i - skip].set_detail(&data[..len])?;
            }
            data = &data[len..];
        }
    }
    ensure!(data.is_empty(), "trailing column bytes");
    Ok(())
}

pub fn read_id(data: &[u8], i: usize) -> u32 {
    le_u32(&data[4 + i * 8..])
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn arithmetic_seek_preserves_slope_sign_nan_and_internal_exceptions() {
        for (base, slope) in [
            (f64::NAN.to_bits(), 13i64),
            (0x8000_0000_0000_1000, -1),
            (9, 0),
            (100_000, -7),
        ] {
            let mut input: Vec<_> = (0..1025)
                .map(|i| SampleRef {
                    ts: i * 15 - 4000,
                    bits: base.wrapping_add((slope * i) as u64),
                    detail: &[],
                })
                .collect();
            let mut data = vec![];
            encode(&input, &mut data, &mut vec![]).unwrap();
            assert_eq!(data[0], if slope == 0 { CONSTANT } else { AFFINE });
            for (lo, hi) in [
                (i64::MIN, i64::MAX),
                (-3985, 10),
                (-3984, 0),
                (1, 1),
                (3300, 9400),
                (50000, 51000),
            ] {
                let expected: Vec<_> = input
                    .iter()
                    .copied()
                    .filter(|p| lo <= p.ts && p.ts <= hi)
                    .map(SampleRef::to_owned)
                    .collect();
                let mut out = vec![];
                decode(&data, lo, hi, &mut out).unwrap();
                assert_eq!(out, expected);
                {
                    let mut pairs = Vec::<[u64; 2]>::new();
                    decode_selected(&data, lo, hi, &mut pairs, false).unwrap();
                    assert_eq!(
                        pairs,
                        expected
                            .iter()
                            .map(|p| [p.ts as u64, p.bits])
                            .collect::<Vec<_>>()
                    );
                }
            }
            assert!(decode(&data[..data.len() - 1], i64::MIN, i64::MAX, &mut vec![]).is_err());
            input[128].bits = kernel::STALE_BITS;
            input[256].ts += 3;
            data.clear();
            encode(&input, &mut data, &mut vec![]).unwrap();
            assert_eq!(data[0] & (IRREGULAR | STALE), IRREGULAR | STALE);
            let mut out = vec![];
            decode(&data, i64::MIN, i64::MAX, &mut out).unwrap();
            assert_eq!(
                out,
                input
                    .iter()
                    .copied()
                    .map(SampleRef::to_owned)
                    .collect::<Vec<_>>()
            );
        }
    }
    #[test]
    fn directly_seekable_values_retain_nan_payloads_and_timestamp_details() {
        for width in 0..=4 {
            for detail in [false, true] {
                let n = 1025;
                let column: Vec<_> = (0..n)
                    .map(|i| {
                        let x = if width == 0 {
                            0
                        } else {
                            ((i as u64 * 0xbd32ea01) & ((1u64 << (width * 8)) - 1)) << 16
                        };
                        SampleRef {
                            ts: -1234 + i * 10,
                            bits: kernel::STALE_BITS ^ x,
                            detail: if detail {
                                &[2, 9, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0]
                            } else {
                                &[]
                            },
                        }
                    })
                    .collect();
                let mut buf = vec![];
                encode(&column, &mut buf, &mut vec![]).unwrap();
                for (lo, hi) in [
                    (i64::MIN, i64::MAX),
                    (-1233, 2900),
                    (126, 126),
                    (121, 125),
                    (9000, 12000),
                ] {
                    let expected: Vec<_> = column
                        .iter()
                        .copied()
                        .filter(|p| p.ts >= lo && p.ts <= hi)
                        .map(SampleRef::to_owned)
                        .collect();
                    let mut out = vec![];
                    decode(&buf, lo, hi, &mut out).unwrap();
                    assert_eq!(out, expected);
                    out.clear();
                    decode_selected(&buf, lo, hi, &mut out, true).unwrap();
                    assert_eq!(
                        out.as_slice(),
                        &expected[expected.len().saturating_sub(1)..]
                    );
                }
            }
        }
    }
    #[test]
    fn irregular_values_roundtrip_with_filtered_detail() {
        let mut x = 123456789u64;
        for count in [1, 2, 7, 99, 511, 512, 513, 1000] {
            let samples: Vec<_> = (0..count)
                .map(|i| {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    SampleRef {
                        ts: i * 100 + (i % 7) - 5000,
                        bits: match i % 7 {
                            0 => kernel::STALE_BITS,
                            1 => f64::NAN.to_bits(),
                            2 => 0,
                            3 => 1u64 << 63,
                            _ => x,
                        },
                        detail: if i % 3 == 0 {
                            &[]
                        } else {
                            &[2, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0]
                        },
                    }
                })
                .collect();
            let mut buf = vec![];
            encode(&samples, &mut buf, &mut vec![]).unwrap();
            for (lo, hi) in [(i64::MIN, i64::MAX), (-4999, 100), (0, 25_002)] {
                let mut out = vec![];
                decode(&buf, lo, hi, &mut out).unwrap();
                assert_eq!(
                    out,
                    samples
                        .iter()
                        .copied()
                        .filter(|p| p.ts >= lo && p.ts <= hi)
                        .map(SampleRef::to_owned)
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn large_signed_span_regular_xor_column_decodes_cleanly() {
        // (n - 1) * stride exceeds i64::MAX, yet first + (n - 1) * stride fits in i64.
        let first = -5_000_000_000_000_000_000i64;
        let stride = 600_000_000_000_000_000i64;
        let samples: Vec<_> = (0..17i64)
            .map(|i| SampleRef {
                ts: (first as i128 + i as i128 * stride as i128) as i64,
                // Vary across all 8 bytes so the column takes the regular XOR path (not PACKED/AFFINE).
                bits: (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15),
                detail: &[],
            })
            .collect();
        let mut buf = Vec::new();
        encode(&samples, &mut buf, &mut Vec::new()).unwrap();
        assert_eq!(buf[0] & (IRREGULAR | CONSTANT | PACKED | DETAIL), 0);
        let mut out = Vec::new();
        decode(&buf, i64::MIN, i64::MAX, &mut out).unwrap();
        assert_eq!(
            out,
            samples
                .iter()
                .copied()
                .map(SampleRef::to_owned)
                .collect::<Vec<_>>()
        );
        // Inverted range returns empty without error.
        out.clear();
        decode(&buf, 100, -100, &mut out).unwrap();
        assert!(out.is_empty());
        // Stamp probes agree with decoded range.
        let last_ts = (first as i128 + 16 * stride as i128) as i64;
        let mid_ts = (first as i128 + 8 * stride as i128) as i64;
        let span = read_stamps(&buf).unwrap();
        assert!(span.has_point_in(first, first));
        assert!(span.has_point_in(last_ts, i64::MAX));
        assert!(!span.has_point_in(first + 1, first + stride - 1));
        assert!(has_point_in(&buf, mid_ts, mid_ts).unwrap());
        assert!(!has_point_in(&buf, first + 1, first + stride - 1).unwrap());
    }

    #[test]
    fn corrupt_and_truncated_codec_blocks_return_err_without_panicking() {
        let samples: Vec<_> = (0..32i64)
            .map(|i| SampleRef {
                ts: 1000 + i * 10 + (i % 3),
                bits: (i as u64).wrapping_mul(0x1234_5678_9abc_def1),
                detail: if i % 4 == 0 {
                    &[2, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0]
                } else {
                    &[]
                },
            })
            .collect();
        let mut encoded = Vec::new();
        encode(&samples, &mut encoded, &mut Vec::new()).unwrap();
        let mut out = Vec::new();
        for end in 0..encoded.len() {
            out.clear();
            let _ = decode(&encoded[..end], i64::MIN, i64::MAX, &mut out);
            let _ = read_stamps(&encoded[..end]);
            let _ = has_point_in(&encoded[..end], 0, 10_000);
            let _ = regular_values(&encoded[..end], &mut Vec::new());
        }
        // Single-byte mutations across header and payload must never panic.
        for pos in 0..encoded.len() {
            let mut mutated = encoded.clone();
            mutated[pos] ^= 0xff;
            out.clear();
            let _ = decode(&mutated, i64::MIN, i64::MAX, &mut out);
            let _ = read_stamps(&mutated);
            let _ = has_point_in(&mutated, 0, 10_000);
            let _ = regular_values(&mutated, &mut Vec::new());
        }
        // Explicit invalid flags, zero count, zero stride, and oversized flags.
        for bad in [
            vec![],
            vec![0xff, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
            vec![PACKED, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
        ] {
            out.clear();
            assert!(decode(&bad, i64::MIN, i64::MAX, &mut out).is_err());
        }
    }

    #[test]
    fn irregular_columns_parity_across_encode_decode_stamps_and_has_point_in() {
        for n in [2usize, 16, 17, 32, 33, 64, 128, 256, 513] {
            for kind in 0..3 {
                let mut cur_ts = 1_700_000_000_000i64;
                let samples: Vec<_> = (0..n)
                    .map(|i| {
                        if i > 0 {
                            cur_ts += match kind {
                                0 => 14_500 + (i as i64 * 37) % 1000,
                                1 => 55_000 + (i as i64 * 997) % 10_000,
                                _ => 50 + (i as i64 * 13) % 70,
                            };
                        }
                        let bits = if kind == 1 {
                            42.5f64.to_bits()
                        } else {
                            ((i as f64) * 0.12345).sin().to_bits()
                        };
                        SampleRef {
                            ts: cur_ts,
                            bits,
                            detail: &[],
                        }
                    })
                    .collect();
                let mut buf = Vec::new();
                encode(&samples, &mut buf, &mut Vec::new()).unwrap();
                let span = read_stamps(&buf).unwrap();
                if n >= 3 {
                    assert_ne!(buf[0] & IRREGULAR, 0);
                    let StampSpan::Irregular(ref times) = span else {
                        panic!("expected irregular stamp span");
                    };
                    assert_eq!(times.len(), n);
                    for (t, s) in times.iter().zip(&samples) {
                        assert_eq!(*t, s.ts);
                    }
                }

                let first = samples[0].ts;
                let mid = samples[n / 2].ts;
                let last = samples[n - 1].ts;
                for (lo, hi) in [
                    (i64::MIN, i64::MAX),
                    (first - 10, first - 1),
                    (first, first),
                    (mid - 1, mid),
                    (mid + 1, last - 1),
                    (last, last + 10),
                    (last + 1, last + 100),
                ] {
                    let expected: Vec<Point> = samples
                        .iter()
                        .copied()
                        .filter(|p| p.ts >= lo && p.ts <= hi)
                        .map(SampleRef::to_owned)
                        .collect();
                    assert_eq!(
                        has_point_in(&buf, lo, hi).unwrap(),
                        !expected.is_empty(),
                        "has_point_in n={n} kind={kind} [{lo}, {hi}]"
                    );
                    assert_eq!(span.has_point_in(lo, hi), !expected.is_empty());

                    let mut out = Vec::new();
                    decode(&buf, lo, hi, &mut out).unwrap();
                    assert_eq!(out, expected, "decode n={n} kind={kind} [{lo}, {hi}]");

                    out.clear();
                    decode_selected(&buf, lo, hi, &mut out, true).unwrap();
                    assert_eq!(
                        out.as_slice(),
                        &expected[expected.len().saturating_sub(1)..],
                        "last_only n={n} kind={kind} [{lo}, {hi}]"
                    );
                }
            }
        }
    }

    #[test]
    fn scaled_dod_bit_exact_roundtrip_compression_and_special_float_rejection() {
        // 1. Fractional gauge & monotonically increasing counter with jitter -> SCALED_DOD.
        let mut gauge: Vec<SampleRef<'_>> = Vec::new();
        let mut counter: Vec<SampleRef<'_>> = Vec::new();
        let mut acc = 10_000i64;
        for i in 0..720i64 {
            let g_int = 4500 + ((i * 17) % 97) - ((i * 13) % 53);
            let g = (g_int as f64) / 100.0;
            gauge.push(SampleRef::float(1_700_000_000_000 + i * 15_000, g));
            acc += 125 + ((i * 31) % 7) - 3;
            let c = (acc as f64) / 1000.0;
            counter.push(SampleRef::float(1_700_000_000_000 + i * 15_000, c));
        }

        let mut words = Vec::new();
        for (label, samples) in [("gauge", &gauge), ("counter", &counter)] {
            let mut buf = Vec::new();
            if !try_regular(samples, &mut buf, &mut words) {
                encode(samples, &mut buf, &mut words).unwrap();
            }
            assert_ne!(buf[0] & SCALED_DOD, 0, "{label} should use SCALED_DOD");

            let packed = zstd::bulk::compress(&buf, 3).unwrap();
            let bps = packed.len() as f64 / samples.len() as f64;
            assert!(
                bps < 1.5,
                "{label} Zstd-3 SCALED_DOD bytes/sample = {bps:.3}, expected < 1.5"
            );

            // Regular values fast path matches every bit.
            let mut dec_words = Vec::new();
            let grid = regular_values(&buf, &mut dec_words).unwrap().unwrap();
            assert_eq!(grid.first, samples[0].ts);
            assert_eq!(grid.stride, 15_000);
            assert_eq!(dec_words.len(), samples.len());
            for (got, want) in dec_words.iter().zip(samples.iter()) {
                assert_eq!(*got, want.bits, "{label} regular_values bit mismatch");
            }

            // Range decode and last_only match every bit.
            let mut pts = Vec::new();
            let lo = samples[100].ts;
            let hi = samples[250].ts;
            decode(&buf, lo, hi, &mut pts).unwrap();
            assert_eq!(pts.len(), 151);
            for (got, want) in pts.iter().zip(&samples[100..=250]) {
                assert_eq!((got.ts, got.bits), (want.ts, want.bits));
            }
            pts.clear();
            decode_selected(&buf, lo, hi, &mut pts, true).unwrap();
            assert_eq!(pts.len(), 1);
            assert_eq!(
                (pts[0].ts, pts[0].bits),
                (samples[250].ts, samples[250].bits)
            );
        }

        // 2. Irregular timestamps + OTLP detail payload with decimal floats.
        let detail_bytes = [0u8, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0];
        let mut irreg = Vec::new();
        let mut ts = 1_000_000i64;
        for i in 0..80i64 {
            ts += 1_000 + (i % 5) * 137;
            let v = ((i * 37 - 500) as f64) / 10_000.0;
            irreg.push(SampleRef {
                ts,
                bits: v.to_bits(),
                detail: &detail_bytes,
            });
        }
        let mut buf = Vec::new();
        encode(&irreg, &mut buf, &mut words).unwrap();
        assert_ne!(buf[0] & SCALED_DOD, 0);
        assert_ne!(buf[0] & DETAIL, 0);
        assert_ne!(buf[0] & IRREGULAR, 0);
        let mut pts = Vec::new();
        decode(&buf, irreg[10].ts, irreg[50].ts, &mut pts).unwrap();
        assert_eq!(pts.len(), 41);
        for (got, want) in pts.iter().zip(&irreg[10..=50]) {
            assert_eq!(
                (got.ts, got.bits, got.detail.as_ref()),
                (want.ts, want.bits, want.detail)
            );
        }

        // 3. Special IEEE-754 bit patterns (-0.0, NaN, StaleNaN, +/-Inf, 0.1+0.2, subnormal)
        //    must be rejected by SCALED_DOD and preserved bit-exact via fallback.
        for special in [
            (-0.0_f64).to_bits(),
            f64::NAN.to_bits(),
            kernel::STALE_BITS,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            (0.1_f64 + 0.2_f64).to_bits(),
            f64::from_bits(1).to_bits(),
        ] {
            let mut mixed: Vec<SampleRef<'_>> = (0..32i64)
                .map(|i| SampleRef::float(1000 + i * 1000, (i as f64) * 0.25))
                .collect();
            mixed[15] = SampleRef {
                ts: 1000 + 15 * 1000,
                bits: special,
                detail: &[],
            };
            let mut encoded = Vec::new();
            encode(&mixed, &mut encoded, &mut words).unwrap();
            assert_eq!(
                encoded[0] & SCALED_DOD,
                0,
                "special bits {special:#018x} must not use SCALED_DOD"
            );
            let mut out = Vec::new();
            decode(&encoded, i64::MIN, i64::MAX, &mut out).unwrap();
            assert_eq!(out.len(), mixed.len());
            for (got, want) in out.iter().zip(&mixed) {
                assert_eq!(
                    got.bits, want.bits,
                    "bit mismatch for special {special:#018x}"
                );
            }
        }
    }
}
