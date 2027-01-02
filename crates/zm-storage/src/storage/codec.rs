//! Per-series column encoding: regular timestamp grids + lossless IEEE-754 bit codecs.
pub(super) mod miniblock;
pub(super) mod transfer;
use super::journal::{le_u32, le_u64};
use crate::{
    kernel,
    model::{Point, SampleRef, check_detail},
};
use anyhow::{Result, bail, ensure};
use smallvec::SmallVec;
use std::cell::RefCell;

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
const SCALED_ORDER2: u8 = 0x10;
/// Stack chunk (zero heap allocation) of decoded SCALED_DOD deltas fed to the reconstruct kernel.
const SCALED_DECODE_CHUNK: usize = 512;

thread_local! {
    static SCALED_SCRATCH: RefCell<Vec<i64>> = const { RefCell::new(Vec::new()) };
    static DECODE_SCRATCH: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

#[inline]
fn zz_enc(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}
#[inline]
fn zz_dec(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}
#[inline]
fn varint_len(v: u64) -> usize {
    (63 - (v | 1).leading_zeros() as usize) / 7 + 1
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
    let (&b0, rest) = s
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("truncated integer"))?;
    if b0 < 128 {
        *s = rest;
        return Ok(b0 as u64);
    }
    let (mut v, mut tail) = ((b0 & 127) as u64, rest);
    for i in 1..10 {
        let (&b, next) = tail
            .split_first()
            .ok_or_else(|| anyhow::anyhow!("truncated integer"))?;
        tail = next;
        ensure!(i != 9 || b <= 1, "integer overflow");
        v |= ((b & 127) as u64) << (7 * i);
        if b < 128 {
            *s = tail;
            return Ok(v);
        }
    }
    bail!("oversized integer")
}
#[inline]
fn scale_word(bits: u64, k: usize) -> Option<i64> {
    kernel::codec::scale_word(bits, POW10[k], MAX_SCALED)
}

/// Lossless decimal-scaled integer delta / delta-of-delta encoder (0-ULP IEEE-754 exact).
///
/// The decimal exponent `k` is the legacy monotone scan result: the smallest `k` accepted by
/// `words[0]`, advanced past every later word that rejects the current `k`; all words must then
/// scale exactly at that final `k`. The common case (every word scales at `words[0]`'s minimal
/// `k`) is a single vectorized `scaled_dod_check` pass; only rejections replay the scalar scan.
fn try_encode_scaled_dod(words: &[u64], max_bytes: usize, out: &mut Vec<u8>) -> bool {
    if words.len() < 4 {
        return false;
    }
    let Some(k0) = (0..POW10.len()).find(|&k| scale_word(words[0], k).is_some()) else {
        return false;
    };
    SCALED_SCRATCH.with(|cell| {
        let mut scaled = cell.borrow_mut();
        scaled.clear();
        let mut k = k0;
        if !kernel::codec::scaled_dod_check(words, POW10[k], MAX_SCALED, &mut scaled) {
            for &bits in &words[1..] {
                while k < POW10.len() && scale_word(bits, k).is_none() {
                    k += 1;
                }
                if k == POW10.len() {
                    return false;
                }
            }
            if !kernel::codec::scaled_dod_check(words, POW10[k], MAX_SCALED, &mut scaled) {
                return false;
            }
        }
        debug_assert_eq!(scaled.len(), words.len());
        let b0 = varint_len(zz_enc(scaled[0]));
        let (mut b1, mut b2, mut prev_d) = (b0, b0, 0i64);
        for (i, w) in scaled.windows(2).enumerate() {
            let d1 = w[1].wrapping_sub(w[0]);
            let l1 = varint_len(zz_enc(d1));
            b1 += l1;
            b2 += if i == 0 {
                l1
            } else {
                varint_len(zz_enc(d1.wrapping_sub(prev_d)))
            };
            prev_d = d1;
        }
        let order2 = scaled.len() >= 3 && b2 < b1;
        let payload = 1 + if order2 { b2 } else { b1 };
        if payload >= max_bytes {
            return false;
        }
        out.reserve(payload);
        out.push((k as u8) | (u8::from(order2) * SCALED_ORDER2));
        varint(out, zz_enc(scaled[0]));
        let mut pd = 0i64;
        for (i, w) in scaled.windows(2).enumerate() {
            let d = w[1].wrapping_sub(w[0]);
            varint(
                out,
                zz_enc(if order2 && i > 0 {
                    d.wrapping_sub(pd)
                } else {
                    d
                }),
            );
            pd = d;
        }
        true
    })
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
    let (k, order2) = ((mode & 0x0f) as usize, mode & SCALED_ORDER2 != 0);
    ensure!(
        k < POW10.len() && (mode & !(0x0f | SCALED_ORDER2)) == 0,
        "invalid scaled column mode"
    );
    let scale = POW10[k];
    let mut acc = zz_dec(read_var(&mut data)?);
    out.clear();
    out.reserve(n);
    out.push(((acc as f64) / scale).to_bits());
    if n <= 1 {
        return Ok(data);
    }
    // i == 1 seeds `delta` for both orders (order-2 accumulates only from i == 2 onward).
    let mut delta = zz_dec(read_var(&mut data)?);
    acc = acc.wrapping_add(delta);
    out.push(((acc as f64) / scale).to_bits());
    let mut chunk = [0i64; SCALED_DECODE_CHUNK];
    let mut rem = n - 2;
    while rem > 0 {
        let c = rem.min(SCALED_DECODE_CHUNK);
        for slot in &mut chunk[..c] {
            *slot = zz_dec(read_var(&mut data)?);
        }
        kernel::codec::scaled_dod_reconstruct(
            &chunk[..c],
            &mut acc,
            &mut delta,
            scale,
            order2,
            out,
        );
        rem -= c;
    }
    Ok(data)
}

fn affine(input: &[SampleRef<'_>], out: &mut Vec<u8>, plain: bool) -> bool {
    let (first, base) = (input[0].ts, input[0].bits);
    let step = input.get(1).map_or(0, |p| p.ts.wrapping_sub(first) as u64);
    if input.len() >= 6 && step != 0 {
        let (last, delta, steps) = (
            input.last().unwrap(),
            input[1].bits.wrapping_sub(base),
            (input.len() - 1) as i128,
        );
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
    let (mut flags, mut fixed_detail) = (0u8, true);
    words.clear();
    for (i, p) in input.iter().enumerate() {
        flags |= u8::from(!p.detail.is_empty()) * DETAIL;
        fixed_detail &= p.detail.len() == input[0].detail.len();
        if i != 0 {
            let prev = input[i - 1].ts;
            ensure!(p.ts > prev, "non-increasing timestamps in block");
            flags |= u8::from(p.ts.wrapping_sub(prev) as u64 != step) * IRREGULAR;
        }
        words.push(p.bits);
    }
    encode_body(
        input,
        out,
        words,
        kernel::variation(words),
        flags,
        fixed_detail,
    );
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
    flags |= u8::from(mask == 0) * CONSTANT;
    if flags & IRREGULAR == 0 && fixed_detail && width <= 4 {
        flags |= (u8::from(width != 0) * PACKED) | (u8::from(flags & DETAIL != 0) * FIXED_DETAIL);
    }
    if (base ^ kernel::STALE_BITS) & !mask == 0 && kernel::first_stale(words).is_some() {
        flags |= STALE;
    }
    let flags_pos = out.len();
    out.push(flags);
    varint(out, input.len() as u64);
    out.extend_from_slice(&first.to_le_bytes());
    if flags & IRREGULAR != 0 {
        kernel::codec::sample_ts_delta(input, out);
    } else if input.len() > 1 {
        varint(out, step);
    }
    out.extend_from_slice(&base.to_le_bytes());
    if flags & (CONSTANT | PACKED | STALE) == 0
        && try_encode_scaled_dod(words, words.len() * 6, out)
    {
        flags = (flags & !(PACKED | FIXED_DETAIL)) | SCALED_DOD;
        out[flags_pos] = flags;
    } else if flags & PACKED != 0 {
        out.push(((offset << 4) | width) as u8);
        kernel::pack(out, &words[1..], base, offset, width);
    } else if flags & CONSTANT == 0 {
        kernel::codec::xor_delta_encode(words, out);
    }
    if flags & FIXED_DETAIL != 0 {
        varint(out, input[0].detail.len() as u64);
        input.iter().for_each(|p| out.extend_from_slice(p.detail));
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
    Ok((flags, n, le_u64(data) as i64, &data[8..]))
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
    let (stamps, mut stride, mut times) = (data, 0, Vec::new());
    if flags & IRREGULAR != 0 {
        if n >= 33 {
            times = vec![0i64; n];
            times[0] = first;
            data = &data[kernel::codec::ts_delta_decode(data, first, &mut times[1..])?..];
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
        if validate_stride(first, n, stride)? < lo {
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
        let (base, mut rest) = (le_u64(h.data), &h.data[8..]);
        let (offset, width) = bit_window(&mut rest)?;
        ensure!(
            rest.len() == (h.n - 1) * width,
            "invalid packed column length"
        );
        grid.packed = Some(kernel::Packed {
            first: (grid.first + grid.stride) as u64,
            step: grid.stride as u64,
            base,
            offset,
            width,
            data: rest,
        });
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
    match header(data, lo, hi)? {
        Some(h) => decode_body(h, lo, hi, out, last_only),
        None => Ok(()),
    }
}

/// Cached decoded detailed column referencing validated detail payloads inside `CachedPage::raw`.
pub(in crate::storage) struct DetailedColumn {
    pub(in crate::storage) times: Box<[i64]>,
    pub(in crate::storage) bits: Box<[u64]>,
    pub(in crate::storage) detail_spans: Box<[(u32, u32)]>,
}
impl DetailedColumn {
    #[inline]
    pub(in crate::storage) fn bytes(&self) -> usize {
        size_of::<Self>()
            + 32
            + self.times.len() * (size_of::<i64>() + size_of::<u64>() + size_of::<(u32, u32)>())
    }
    #[inline]
    pub(in crate::storage) fn slice_range(&self, lo: i64, hi: i64) -> std::ops::Range<usize> {
        let s = self.times.partition_point(|&t| t < lo);
        let e = self.times.partition_point(|&t| t <= hi);
        s..e
    }
    pub(in crate::storage) fn probe_ts_sorted(
        &self,
        page_raw: &[u8],
        targets: &[i64],
        out: &mut Vec<Point>,
    ) {
        if targets.is_empty()
            || self.times.is_empty()
            || self.times[0] > *targets.last().unwrap()
            || *self.times.last().unwrap() < targets[0]
        {
            return;
        }
        let mut lo = 0usize;
        for &t in targets {
            lo += self.times[lo..].partition_point(|&ts| ts < t);
            if lo >= self.times.len() {
                break;
            }
            if self.times[lo] == t {
                let (off, len) = self.detail_spans[lo];
                let detail = if len == 0 {
                    Box::default()
                } else {
                    page_raw[off as usize..off as usize + len as usize].into()
                };
                out.push(Point {
                    ts: t,
                    bits: self.bits[lo],
                    detail,
                });
                lo += 1;
            }
        }
    }
}

struct SpanPoint {
    ts: i64,
    bits: u64,
    detail_addr: usize,
    detail_len: u32,
}
impl Value for SpanPoint {
    #[inline]
    fn pair(ts: i64, bits: u64) -> Self {
        Self {
            ts,
            bits,
            detail_addr: 0,
            detail_len: 0,
        }
    }
    #[inline]
    fn set_detail(&mut self, data: &[u8]) -> Result<()> {
        check_detail(data)?;
        if !data.is_empty() {
            self.detail_addr = data.as_ptr() as usize;
            self.detail_len =
                u32::try_from(data.len()).map_err(|_| anyhow::anyhow!("detail too large"))?;
        }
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

pub(in crate::storage) fn decode_detailed_column(
    page_raw: &[u8],
    col_range: std::ops::Range<usize>,
) -> Result<DetailedColumn> {
    let col_slice = &page_raw[col_range.clone()];
    let mut pts = Vec::<SpanPoint>::new();
    decode_selected(col_slice, i64::MIN, i64::MAX, &mut pts, false)?;
    let col_start = col_slice.as_ptr() as usize;
    let col_end = col_start + col_slice.len();
    let mut times = Vec::with_capacity(pts.len());
    let mut bits = Vec::with_capacity(pts.len());
    let mut detail_spans = Vec::with_capacity(pts.len());
    for p in pts {
        times.push(p.ts);
        bits.push(p.bits);
        if p.detail_len == 0 {
            detail_spans.push((0, 0));
        } else {
            let len = p.detail_len as usize;
            ensure!(
                p.detail_addr >= col_start && p.detail_addr + len <= col_end,
                "detail slice out of column bounds"
            );
            let off = col_range.start + (p.detail_addr - col_start);
            detail_spans.push((
                u32::try_from(off).map_err(|_| anyhow::anyhow!("page offset overflow"))?,
                p.detail_len,
            ));
        }
    }
    Ok(DetailedColumn {
        times: times.into_boxed_slice(),
        bits: bits.into_boxed_slice(),
        detail_spans: detail_spans.into_boxed_slice(),
    })
}

pub(super) fn has_point_in(data: &[u8], lo: i64, hi: i64) -> Result<bool> {
    if lo > hi {
        return Ok(false);
    }
    let (flags, n, first, mut data) = parse_prefix(data)?;
    if first > hi || (first < lo && n == 1) {
        return Ok(false);
    }
    if first >= lo {
        return Ok(true);
    }
    if flags & IRREGULAR == 0 {
        let stride = read_var(&mut data)?;
        validate_stride(first, n, stride)?;
        let i = ((lo as i128 - first as i128) as u128).div_ceil(stride as u128);
        return Ok(i < n as u128 && first as i128 + (i as i128) * (stride as i128) <= hi as i128);
    }
    let (mut ts, mut rem) = (first, n - 1);
    if rem >= 32 {
        let mut buf = [0i64; 64];
        while rem > 0 {
            let k = rem.min(buf.len());
            data = &data[kernel::codec::ts_delta_decode(data, ts, &mut buf[..k])?..];
            ts = buf[k - 1];
            if ts >= lo {
                return Ok(buf[buf[..k].partition_point(|&t| t < lo)] <= hi);
            }
            rem -= k;
        }
        return Ok(false);
    }
    for _ in 0..rem {
        let next = ts.wrapping_add(read_var(&mut data)? as i64);
        ensure!(next > ts, "invalid timestamp delta");
        ts = next;
        if ts >= lo {
            return Ok(ts <= hi);
        }
    }
    Ok(false)
}

/// Fast point-probe for sorted target timestamps: checks timestamps first and avoids
/// decoding float/detail payloads whenever no target timestamp exists in the column.
pub(super) fn probe_ts_sorted(data: &[u8], targets: &[i64], out: &mut Vec<Point>) -> Result<()> {
    if targets.is_empty() {
        return Ok(());
    }
    let (flags, n, first, mut cur) = parse_prefix(data)?;
    let (t_min, t_max) = (targets[0], *targets.last().unwrap());
    if first > t_max || (n == 1 && first < t_min) {
        return Ok(());
    }
    let mut hit_ts: SmallVec<[i64; 4]> = SmallVec::new();
    if flags & IRREGULAR == 0 {
        let stride = if n > 1 {
            let s = read_var(&mut cur)?;
            if validate_stride(first, n, s)? < t_min {
                return Ok(());
            }
            s
        } else {
            0
        };
        for &t in targets {
            if t < first {
                continue;
            }
            if stride == 0 {
                if t == first {
                    hit_ts.push(t);
                }
                break;
            }
            let diff = t.wrapping_sub(first) as u64;
            if diff.is_multiple_of(stride) && (diff / stride) < n as u64 {
                hit_ts.push(t);
            }
        }
    } else {
        let mut ti = targets.partition_point(|&t| t < first);
        if ti < targets.len() && targets[ti] == first {
            hit_ts.push(first);
            ti += 1;
        }
        let (mut ts, mut rem) = (first, n - 1);
        if rem >= 32 {
            let mut buf = [0i64; 64];
            while rem > 0 && ti < targets.len() {
                let k = rem.min(buf.len());
                cur = &cur[kernel::codec::ts_delta_decode(cur, ts, &mut buf[..k])?..];
                ts = buf[k - 1];
                if ts >= targets[ti] {
                    let mut bi = buf[..k].partition_point(|&t| t < targets[ti]);
                    while bi < k && ti < targets.len() {
                        match buf[bi].cmp(&targets[ti]) {
                            std::cmp::Ordering::Less => bi += 1,
                            std::cmp::Ordering::Greater => ti += 1,
                            std::cmp::Ordering::Equal => {
                                hit_ts.push(buf[bi]);
                                bi += 1;
                                ti += 1;
                            }
                        }
                    }
                }
                if ts >= t_max {
                    break;
                }
                rem -= k;
            }
        } else {
            for _ in 0..rem {
                if ti >= targets.len() {
                    break;
                }
                let next = ts.wrapping_add(read_var(&mut cur)? as i64);
                ensure!(next > ts, "invalid timestamp delta");
                ts = next;
                while ti < targets.len() && targets[ti] < ts {
                    ti += 1;
                }
                if ti < targets.len() && targets[ti] == ts {
                    hit_ts.push(ts);
                    ti += 1;
                }
                if ts >= t_max {
                    break;
                }
            }
        }
    }
    for t in hit_ts {
        decode_selected(data, t, t, out, false)?;
    }
    Ok(())
}

fn emit_decoded_words<T: Value>(
    h: &Header<'_>,
    words: &[u64],
    (lo, hi): (i64, i64),
    last_only: bool,
    out: &mut Vec<T>,
) -> Result<usize> {
    if h.flags & IRREGULAR == 0 {
        if h.n > 1 {
            validate_stride(h.first, h.n, h.stride)?;
        }
        let (begin, end) = regular_bounds(h.first, h.stride, h.n, lo, hi, last_only);
        out.extend(
            words[begin.min(end)..end]
                .iter()
                .enumerate()
                .map(|(o, &w)| {
                    T::pair(
                        h.first
                            .wrapping_add(h.stride.wrapping_mul((begin + o) as u64) as i64),
                        w,
                    )
                }),
        );
        return Ok(begin);
    }
    if !h.times.is_empty() {
        let (mut begin, end) = (
            h.times.partition_point(|&t| t < lo),
            h.times.partition_point(|&t| t <= hi),
        );
        if last_only && begin < end {
            begin = end - 1;
        }
        out.extend((begin..end).map(|i| T::pair(h.times[i], words[i])));
        return Ok(begin);
    }
    let (mut stamps, start, mut skip, mut ts) = (h.stamps, out.len(), 0usize, h.first);
    for (i, &w) in words.iter().enumerate() {
        if i != 0 {
            let next = ts.wrapping_add(read_var(&mut stamps)? as i64);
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
            out.push(T::pair(ts, w));
        }
    }
    Ok(skip)
}

fn read_details<'a, T: Value>(
    mut data: &'a [u8],
    count: usize,
    skip: usize,
    start: usize,
    out: &mut [T],
) -> Result<&'a [u8]> {
    for i in 0..count {
        let len = read_var(&mut data)? as usize;
        ensure!(data.len() >= len, "truncated sample detail");
        if i >= skip && start + (i - skip) < out.len() {
            out[start + i - skip].set_detail(&data[..len])?;
        }
        data = &data[len..];
    }
    Ok(data)
}

fn decode_body<T: Value>(
    h: Header<'_>,
    lo: i64,
    hi: i64,
    out: &mut Vec<T>,
    last_only: bool,
) -> Result<()> {
    ensure!(h.data.len() >= 8, "truncated sample bits");
    let (mut bits, mut data) = (le_u64(h.data), &h.data[8..]);
    let reg_bounds = (h.flags & IRREGULAR == 0)
        .then(|| regular_bounds(h.first, h.stride, h.n, lo, hi, last_only));
    if let Some((begin, end)) = reg_bounds
        && begin >= end
    {
        return Ok(());
    }
    let fast_xor = h.flags & (SCALED_DOD | CONSTANT | PACKED | AFFINE | FIXED_DETAIL | DETAIL) == 0
        && (!h.times.is_empty() || (h.flags & IRREGULAR == 0 && h.n >= 17 && kernel::enabled()));
    if h.flags & SCALED_DOD != 0 || fast_xor {
        let scaled = h.flags & SCALED_DOD != 0;
        ensure!(
            !scaled || h.flags & (CONSTANT | PACKED | AFFINE | FIXED_DETAIL) == 0,
            "invalid scaled column flags"
        );
        let has_detail = h.flags & DETAIL != 0;
        let known_bounds = if let Some(b) = reg_bounds {
            Some(b)
        } else if !h.times.is_empty() {
            let mut begin = h.times.partition_point(|&t| t < lo);
            let end = h.times.partition_point(|&t| t <= hi);
            if begin >= end {
                return Ok(());
            }
            if last_only {
                begin = end - 1;
            }
            Some((begin, end))
        } else {
            None
        };
        let decode_len = if !has_detail && let Some((_, end)) = known_bounds {
            end
        } else {
            h.n
        };
        let start = out.len();
        let (rest, skip) = DECODE_SCRATCH.with(|cell| -> Result<(&[u8], usize)> {
            let mut decoded = cell.borrow_mut();
            let rest = if scaled {
                let r = decode_scaled_dod_words(data, decode_len, &mut decoded)?;
                ensure!(decoded[0] == bits, "scaled column base mismatch");
                r
            } else {
                decoded.resize(decode_len, 0);
                decoded[0] = bits;
                if decode_len > 1 {
                    &data[kernel::codec::xor_delta_decode(
                        data,
                        bits,
                        &mut decoded[1..decode_len],
                    )?..]
                } else {
                    data
                }
            };
            let skip = if let Some((begin, end)) = known_bounds {
                if h.flags & IRREGULAR == 0 {
                    if h.n > 1 {
                        validate_stride(h.first, h.n, h.stride)?;
                    }
                    out.extend(decoded[begin..end].iter().enumerate().map(|(o, &w)| {
                        T::pair(
                            h.first
                                .wrapping_add(h.stride.wrapping_mul((begin + o) as u64) as i64),
                            w,
                        )
                    }));
                } else {
                    out.extend((begin..end).map(|i| T::pair(h.times[i], decoded[i])));
                }
                begin
            } else {
                emit_decoded_words(&h, &decoded[..decode_len], (lo, hi), last_only, out)?
            };
            Ok((rest, skip))
        })?;
        if has_detail {
            let detail_count = known_bounds.map_or(h.n, |(_, end)| end);
            data = read_details(rest, detail_count, skip, start, out)?;
            if detail_count == h.n {
                ensure!(data.is_empty(), "trailing column bytes");
            }
        } else if decode_len == h.n {
            ensure!(rest.is_empty(), "trailing column bytes");
        }
        return Ok(());
    }
    if h.flags == AFFINE
        || h.flags & (PACKED | FIXED_DETAIL) != 0
        || (h.flags & IRREGULAR == 0 && h.flags & CONSTANT != 0)
    {
        let (mut begin, end) =
            reg_bounds.unwrap_or_else(|| regular_bounds(h.first, h.stride, h.n, lo, hi, last_only));
        if h.flags == AFFINE || h.flags & !STALE == CONSTANT {
            let delta = if h.flags == AFFINE {
                ensure!(h.n >= 2 && data.len() == 8, "invalid affine column");
                le_u64(data)
            } else {
                ensure!(data.is_empty(), "trailing constant data");
                0
            };
            let ts = (h.first as u64).wrapping_add(h.stride.wrapping_mul(begin as u64));
            let val = bits.wrapping_add(delta.wrapping_mul(begin as u64));
            T::series(out, [ts, val], [h.stride, delta], end.saturating_sub(begin));
            return Ok(());
        }
        if h.flags & (PACKED | FIXED_DETAIL) == 0 {
            // Regular CONSTANT + variable DETAIL: jump directly to begin..end without scanning 0..begin timestamps.
            let start = out.len();
            let ts = (h.first as u64).wrapping_add(h.stride.wrapping_mul(begin as u64));
            T::series(out, [ts, bits], [h.stride, 0], end.saturating_sub(begin));
            data = read_details(data, end, begin, start, out)?;
            if end == h.n {
                ensure!(data.is_empty(), "trailing column bytes");
            }
            return Ok(());
        }
        ensure!(
            h.flags & IRREGULAR == 0
                && (h.flags & PACKED == 0) != (h.flags & CONSTANT == 0)
                && (h.flags & FIXED_DETAIL == 0) == (h.flags & DETAIL == 0),
            "invalid packed column"
        );
        let (offset, width) = if h.flags & PACKED != 0 {
            bit_window(&mut data)?
        } else {
            (0, 0)
        };
        let (values, mut details) = data
            .split_at_checked((h.n - 1) * width)
            .ok_or_else(|| anyhow::anyhow!("truncated packed column"))?;
        let bytes = if h.flags & FIXED_DETAIL != 0 {
            usize::try_from(read_var(&mut details)?)?
        } else {
            0
        };
        ensure!(
            bytes.checked_mul(h.n) == Some(details.len()),
            "truncated fixed sample details"
        );
        out.reserve(end.saturating_sub(begin));
        if bytes == 0 && width != 0 && begin < end {
            if begin == 0 {
                out.push(T::pair(h.first, bits));
                begin = 1;
            }
            let first = (h.first as u64).wrapping_add(h.stride.wrapping_mul(begin as u64));
            T::packed(
                out,
                kernel::Packed {
                    first,
                    step: h.stride,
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
            let mut pt = T::pair(h.first.wrapping_add((h.stride * i as u64) as i64), word);
            if bytes > 0 {
                pt.set_detail(&details[i * bytes..(i + 1) * bytes])?;
            }
            out.push(pt);
        }
        return Ok(());
    }
    let has_detail = h.flags & DETAIL != 0;
    let loop_end = if !has_detail && let Some((_, end)) = reg_bounds {
        end
    } else {
        h.n
    };
    let (mut stamps, mut ts, start, mut skip) = (h.stamps, h.first, out.len(), 0usize);
    for i in 0..loop_end {
        if i != 0 {
            ts = if !h.times.is_empty() {
                h.times[i]
            } else {
                let next = ts.wrapping_add(if h.flags & IRREGULAR != 0 {
                    read_var(&mut stamps)?
                } else {
                    h.stride
                } as i64);
                ensure!(next > ts, "invalid timestamp delta");
                next
            };
            if h.flags & CONSTANT == 0 {
                let (&desc, rest) = data
                    .split_first()
                    .ok_or_else(|| anyhow::anyhow!("truncated value column"))?;
                data = rest;
                if desc != 0 {
                    let (offset, width) = ((desc >> 4) as usize, (desc & 15) as usize);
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
    if has_detail {
        let detail_count = reg_bounds.map_or(h.n, |(_, end)| end);
        data = read_details(data, detail_count, skip, start, out)?;
        if detail_count == h.n {
            ensure!(data.is_empty(), "trailing column bytes");
        }
    } else if loop_end == h.n {
        ensure!(data.is_empty(), "trailing column bytes");
    }
    Ok(())
}

pub fn read_id(data: &[u8], i: usize) -> u32 {
    le_u32(&data[4 + i * 8..])
}

#[cfg(test)]
mod tests {
    use super::*;

    enum StampSpan {
        Regular { first: i64, stride: u64, len: u32 },
        Irregular(Box<[i64]>),
    }
    impl StampSpan {
        fn has_point_in(&self, lo: i64, hi: i64) -> bool {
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
                    let i = ((lo as i128 - *first as i128) as u128).div_ceil(*stride as u128);
                    *first as i128 + (i as i128) * (*stride as i128) <= hi as i128
                }
                Self::Irregular(times) => {
                    if times.is_empty() || hi < times[0] || lo > times[times.len() - 1] {
                        return false;
                    }
                    let pos = times.partition_point(|&t| t < lo);
                    pos < times.len() && times[pos] <= hi
                }
            }
        }
    }
    fn read_stamps(data: &[u8]) -> Result<StampSpan> {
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
        let first = -5_000_000_000_000_000_000i64;
        let stride = 600_000_000_000_000_000i64;
        let samples: Vec<_> = (0..17i64)
            .map(|i| SampleRef {
                ts: (first as i128 + i as i128 * stride as i128) as i64,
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
        out.clear();
        decode(&buf, 100, -100, &mut out).unwrap();
        assert!(out.is_empty());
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
        for pos in 0..encoded.len() {
            let mut mutated = encoded.clone();
            mutated[pos] ^= 0xff;
            out.clear();
            let _ = decode(&mutated, i64::MIN, i64::MAX, &mut out);
            let _ = read_stamps(&mutated);
            let _ = has_point_in(&mutated, 0, 10_000);
            let _ = regular_values(&mutated, &mut Vec::new());
        }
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
                        panic!("expected irregular stamp span")
                    };
                    assert_eq!(times.len(), n);
                    for (t, s) in times.iter().zip(&samples) {
                        assert_eq!(*t, s.ts);
                    }
                }
                let (first, mid, last) = (samples[0].ts, samples[n / 2].ts, samples[n - 1].ts);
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
                    assert_eq!(has_point_in(&buf, lo, hi).unwrap(), !expected.is_empty());
                    assert_eq!(span.has_point_in(lo, hi), !expected.is_empty());
                    let mut out = Vec::new();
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
    fn scaled_dod_bit_exact_roundtrip_compression_and_special_float_rejection() {
        let (mut gauge, mut counter, mut acc) = (Vec::new(), Vec::new(), 10_000i64);
        for i in 0..720i64 {
            let g = ((4500 + ((i * 17) % 97) - ((i * 13) % 53)) as f64) / 100.0;
            gauge.push(SampleRef::float(1_700_000_000_000 + i * 15_000, g));
            acc += 125 + ((i * 31) % 7) - 3;
            counter.push(SampleRef::float(
                1_700_000_000_000 + i * 15_000,
                (acc as f64) / 1000.0,
            ));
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
            assert!(bps < 1.5, "{label} bps={bps:.3}");
            let mut dec_words = Vec::new();
            let grid = regular_values(&buf, &mut dec_words).unwrap().unwrap();
            assert_eq!(
                (grid.first, grid.stride, dec_words.len()),
                (samples[0].ts, 15_000, samples.len())
            );
            for (got, want) in dec_words.iter().zip(samples.iter()) {
                assert_eq!(*got, want.bits);
            }
            let (mut pts, lo, hi) = (Vec::new(), samples[100].ts, samples[250].ts);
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
        let detail_bytes = [0u8, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0];
        let (mut irreg, mut ts) = (Vec::new(), 1_000_000i64);
        for i in 0..80i64 {
            ts += 1_000 + (i % 5) * 137;
            irreg.push(SampleRef {
                ts,
                bits: (((i * 37 - 500) as f64) / 10_000.0).to_bits(),
                detail: &detail_bytes,
            });
        }
        let mut buf = Vec::new();
        encode(&irreg, &mut buf, &mut words).unwrap();
        assert_eq!(
            buf[0] & (SCALED_DOD | DETAIL | IRREGULAR),
            SCALED_DOD | DETAIL | IRREGULAR
        );
        let mut pts = Vec::new();
        decode(&buf, irreg[10].ts, irreg[50].ts, &mut pts).unwrap();
        assert_eq!(pts.len(), 41);
        for (got, want) in pts.iter().zip(&irreg[10..=50]) {
            assert_eq!(
                (got.ts, got.bits, got.detail.as_ref()),
                (want.ts, want.bits, want.detail)
            );
        }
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
            assert_eq!(encoded[0] & SCALED_DOD, 0);
            let mut out = Vec::new();
            decode(&encoded, i64::MIN, i64::MAX, &mut out).unwrap();
            assert_eq!(out.len(), mixed.len());
            for (got, want) in out.iter().zip(&mixed) {
                assert_eq!(got.bits, want.bits);
            }
        }
    }

    #[test]
    fn codec_subrange_and_probe_parity() {
        let mut words = Vec::new();
        let detail_a = [1u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xaa, 0xbb, 0xcc];
        let detail_b = [1u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xdd, 0xee];
        // Build columns covering: CONSTANT, AFFINE, PACKED, SCALED_DOD, REGULAR+XOR,
        // CONSTANT+variable DETAIL (native histogram shape), IRREGULAR+XOR, IRREGULAR+SCALED_DOD+DETAIL.
        let base_ts = 1_700_000_000_000i64;
        let datasets: Vec<(&str, Vec<SampleRef<'_>>)> = vec![
            (
                "constant",
                (0..256i64)
                    .map(|i| SampleRef::float(base_ts + i * 15_000, 42.0))
                    .collect(),
            ),
            (
                "affine",
                (0..256i64)
                    .map(|i| SampleRef {
                        ts: base_ts + i * 15_000,
                        bits: 1000u64.wrapping_add((i as u64).wrapping_mul(17)),
                        detail: &[],
                    })
                    .collect(),
            ),
            (
                "packed",
                (0..256i64)
                    .map(|i| SampleRef {
                        ts: base_ts + i * 15_000,
                        bits: 0x3ff0_0000_0000_0000u64 ^ ((i as u64) & 0xff),
                        detail: &[],
                    })
                    .collect(),
            ),
            (
                "scaled_dod",
                (0..256i64)
                    .map(|i| {
                        SampleRef::float(
                            base_ts + i * 15_000,
                            ((1000 + i * 7 + (i % 5)) as f64) / 100.0,
                        )
                    })
                    .collect(),
            ),
            (
                "regular_xor",
                (0..256i64)
                    .map(|i| SampleRef {
                        ts: base_ts + i * 15_000,
                        bits: if i == 100 {
                            (-0.0_f64).to_bits()
                        } else if i == 101 {
                            kernel::STALE_BITS
                        } else {
                            ((i as f64) * 0.1234567).sin().to_bits()
                        },
                        detail: &[],
                    })
                    .collect(),
            ),
            (
                "constant_var_detail",
                (0..256i64)
                    .map(|i| SampleRef {
                        ts: base_ts + i * 15_000,
                        bits: 0,
                        detail: if i % 2 == 0 { &detail_a } else { &detail_b },
                    })
                    .collect(),
            ),
            (
                "irregular_xor",
                (0..256i64)
                    .map(|i| SampleRef {
                        ts: base_ts + i * 15_000 + (i % 7) * 113,
                        bits: ((i as f64) * 0.777).cos().to_bits(),
                        detail: &[],
                    })
                    .collect(),
            ),
            (
                "irregular_detail",
                (0..120i64)
                    .map(|i| SampleRef {
                        ts: base_ts + i * 10_000 + (i % 5) * 97,
                        bits: (((i * 19) as f64) / 100.0).to_bits(),
                        detail: if i % 3 == 0 { &detail_a } else { &detail_b },
                    })
                    .collect(),
            ),
        ];

        for (label, samples) in &datasets {
            let mut buf = Vec::new();
            encode(samples, &mut buf, &mut words).unwrap();
            let first = samples[0].ts;
            let mid = samples[samples.len() / 2].ts;
            let last = samples.last().unwrap().ts;
            for (lo, hi) in [
                (i64::MIN, i64::MAX),
                (first - 10, first - 1),
                (first, first),
                (first + 1, first + 50), // between regular ticks!
                (first, samples[5].ts),
                (samples[10].ts, samples[25].ts),
                (mid - 1, mid + 1),
                (samples[samples.len() - 8].ts, last),
                (last + 1, last + 1000),
            ] {
                let want: Vec<Point> = samples
                    .iter()
                    .copied()
                    .filter(|p| p.ts >= lo && p.ts <= hi)
                    .map(SampleRef::to_owned)
                    .collect();
                let mut got = Vec::new();
                decode(&buf, lo, hi, &mut got).unwrap();
                assert_eq!(got, want, "{label} decode [{lo}, {hi}]");
                got.clear();
                decode_selected(&buf, lo, hi, &mut got, true).unwrap();
                assert_eq!(
                    got.as_slice(),
                    &want[want.len().saturating_sub(1)..],
                    "{label} last_only [{lo}, {hi}]"
                );
            }
            // Test probe_ts_sorted on misses, single hit, and multi-hit.
            let mut targets = vec![first - 5, first, first + 7, mid, mid + 3, last, last + 99];
            targets.sort_unstable();
            targets.dedup();
            let mut probed = Vec::new();
            probe_ts_sorted(&buf, &targets, &mut probed).unwrap();
            let want_probed: Vec<Point> = samples
                .iter()
                .copied()
                .filter(|p| targets.binary_search(&p.ts).is_ok())
                .map(SampleRef::to_owned)
                .collect();
            assert_eq!(probed, want_probed, "{label} probe_ts_sorted hits");

            let miss_targets = vec![first - 1, first + 1, mid + 2, last + 1];
            probed.clear();
            probe_ts_sorted(&buf, &miss_targets, &mut probed).unwrap();
            assert!(probed.is_empty(), "{label} probe_ts_sorted misses");
        }
    }

    // ---- SCALED_DOD kernel wiring: verbatim pre-kernel scalar references ----
    fn mix(i: u64) -> u64 {
        let mut z = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    const NEG_ZERO_BITS: u64 = 0x8000_0000_0000_0000;
    const EXP_INF_MASK: u64 = 0x7ff0_0000_0000_0000;

    fn ref_scale_word(bits: u64, k: usize) -> Option<i64> {
        if bits == NEG_ZERO_BITS || (bits & EXP_INF_MASK) == EXP_INF_MASK {
            return None;
        }
        let p = POW10[k];
        let s = (f64::from_bits(bits) * p).round();
        (s.is_finite() && s.abs() <= MAX_SCALED)
            .then_some(s as i64)
            .filter(|&si| ((si as f64) / p).to_bits() == bits)
    }

    fn ref_try_encode_scaled_dod(words: &[u64], max_bytes: usize, out: &mut Vec<u8>) -> bool {
        if words.len() < 4 {
            return false;
        }
        let mut k = 0usize;
        for &bits in words {
            while k < POW10.len() && ref_scale_word(bits, k).is_none() {
                k += 1;
            }
            if k == POW10.len() {
                return false;
            }
        }
        let mut scaled = Vec::with_capacity(words.len());
        let (mut b1, mut b2, mut prev, mut prev_d) = (0usize, 0usize, 0i64, 0i64);
        for (i, &bits) in words.iter().enumerate() {
            let Some(si) = ref_scale_word(bits, k) else {
                return false;
            };
            scaled.push(si);
            if i == 0 {
                let b = varint_len(zz_enc(si));
                (b1, b2) = (b, b);
            } else {
                let d1 = si.wrapping_sub(prev);
                let l1 = varint_len(zz_enc(d1));
                b1 += l1;
                b2 += if i == 1 {
                    l1
                } else {
                    varint_len(zz_enc(d1.wrapping_sub(prev_d)))
                };
                prev_d = d1;
            }
            prev = si;
        }
        let order2 = scaled.len() >= 3 && b2 < b1;
        let payload = 1 + if order2 { b2 } else { b1 };
        if payload >= max_bytes {
            return false;
        }
        out.push((k as u8) | (u8::from(order2) * SCALED_ORDER2));
        varint(out, zz_enc(scaled[0]));
        let mut pd = 0i64;
        for (i, w) in scaled.windows(2).enumerate() {
            let d = w[1].wrapping_sub(w[0]);
            varint(
                out,
                zz_enc(if order2 && i > 0 {
                    d.wrapping_sub(pd)
                } else {
                    d
                }),
            );
            pd = d;
        }
        true
    }

    fn ref_decode_scaled_dod_words<'a>(
        mut data: &'a [u8],
        n: usize,
        out: &mut Vec<u64>,
    ) -> Result<&'a [u8]> {
        let (&mode, rest) = data
            .split_first()
            .ok_or_else(|| anyhow::anyhow!("truncated scaled column"))?;
        data = rest;
        let (k, order2) = ((mode & 0x0f) as usize, mode & SCALED_ORDER2 != 0);
        ensure!(
            k < POW10.len() && (mode & !(0x0f | SCALED_ORDER2)) == 0,
            "invalid scaled column mode"
        );
        let scale = POW10[k];
        let mut acc = zz_dec(read_var(&mut data)?);
        out.clear();
        out.push(((acc as f64) / scale).to_bits());
        let mut delta = 0i64;
        for i in 1..n {
            let v = zz_dec(read_var(&mut data)?);
            delta = if order2 && i > 1 {
                delta.wrapping_add(v)
            } else {
                v
            };
            acc = acc.wrapping_add(delta);
            out.push(((acc as f64) / scale).to_bits());
        }
        Ok(data)
    }

    /// Asserts identical accept/reject, byte-for-byte encoding, and 0-ULP decode round-trip.
    fn assert_scaled_parity(words: &[u64], label: &str) -> Option<u8> {
        for max_bytes in [usize::MAX, words.len() * 6, words.len() * 2] {
            let (mut got, mut want) = (vec![0xeeu8], vec![0xeeu8]);
            let ok = try_encode_scaled_dod(words, max_bytes, &mut got);
            let ok_ref = ref_try_encode_scaled_dod(words, max_bytes, &mut want);
            assert_eq!(
                ok, ok_ref,
                "{label}: accept mismatch (max_bytes={max_bytes})"
            );
            if !ok {
                continue;
            }
            assert_eq!(
                got, want,
                "{label}: encoding mismatch (max_bytes={max_bytes})"
            );
            let mut payload = got[1..].to_vec();
            payload.extend_from_slice(&[0xab, 0xcd]);
            let mut dec = Vec::new();
            let rest = decode_scaled_dod_words(&payload, words.len(), &mut dec).unwrap();
            assert_eq!(rest, &[0xab, 0xcd], "{label}: consumed mismatch");
            assert_eq!(dec, words, "{label}: decode mismatch");
            if max_bytes == usize::MAX {
                return Some(got[1]);
            }
        }
        None
    }

    #[test]
    fn scaled_dod_kernel_encode_decode_matches_scalar_reference_bit_exact() {
        let lens = [4usize, 5, 7, 8, 9, 64, 513, 2000];
        let (mut seen_order1, mut seen_order2) = ([false; 10], [false; 10]);
        for (k, &p) in POW10.iter().enumerate() {
            for &n in &lens {
                // Order-1 friendly: pseudo-random walk (varying deltas, signs, magnitudes).
                let walk: Vec<u64> = (0..n as u64)
                    .map(|i| {
                        let m = (mix(i ^ ((k as u64) << 32)) % 2_000_001) as i64;
                        ((m - 1_000_000) as f64 / p).to_bits()
                    })
                    .collect();
                if let Some(mode) = assert_scaled_parity(&walk, &format!("walk k={k} n={n}")) {
                    seen_order1[(mode & 0x0f) as usize] |= mode & SCALED_ORDER2 == 0;
                }
                // Order-2 friendly: counter with a steady increment.
                let ctr: Vec<u64> = (0..n as i64)
                    .map(|i| ((1_000_003 + i * 1_237 + (i % 3)) as f64 / p).to_bits())
                    .collect();
                if let Some(mode) = assert_scaled_parity(&ctr, &format!("ctr k={k} n={n}")) {
                    seen_order2[(mode & 0x0f) as usize] |= mode & SCALED_ORDER2 != 0;
                }
                // Extreme magnitudes: +/-MAX_SCALED (wrapping-scale deltas near 2^53).
                let max_s = MAX_SCALED as i64;
                let ext: Vec<u64> = (0..n as i64)
                    .map(|i| {
                        let v = match i % 4 {
                            0 => max_s,
                            1 => -max_s,
                            2 => 0,
                            _ => max_s - i,
                        };
                        ((v as f64) / p).to_bits()
                    })
                    .collect();
                assert_scaled_parity(&ext, &format!("extreme k={k} n={n}"));
            }
        }
        assert!(
            seen_order1.iter().all(|&s| s),
            "order1 coverage {seen_order1:?}"
        );
        assert!(
            seen_order2.iter().all(|&s| s),
            "order2 coverage {seen_order2:?}"
        );

        // Edge floats anywhere in the column: all must reject identically.
        for special in [
            (-0.0_f64).to_bits(),
            f64::NAN.to_bits(),
            0x7ff8_dead_beef_0001,
            kernel::STALE_BITS,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            f64::from_bits(1).to_bits(),
            (0.1_f64 + 0.2_f64).to_bits(),
            (MAX_SCALED + 1.0).to_bits(),
        ] {
            for pos in [0usize, 1, 3, 7, 8, 63] {
                let mut w: Vec<u64> = (0..64).map(|i| (i as f64 * 0.25).to_bits()).collect();
                w[pos] = special;
                assert_eq!(
                    assert_scaled_parity(&w, &format!("special pos={pos}")),
                    None
                );
            }
        }
        // `k` advances mid-column (words[0] minimal k=0 -> final k=3).
        let mut adv: Vec<u64> = (0..100).map(|i| (i as f64).to_bits()).collect();
        adv[40] = 0.5f64.to_bits();
        adv[77] = 0.125f64.to_bits();
        assert_eq!(
            assert_scaled_parity(&adv, "advance").map(|m| m & 0x0f),
            Some(3)
        );
        // Advancing `k` breaks an earlier word (4e15 * 10 > MAX_SCALED): reject identically.
        let mut broken: Vec<u64> = (0..16).map(|i| (i as f64).to_bits()).collect();
        broken[0] = 4e15f64.to_bits();
        broken[9] = 0.5f64.to_bits();
        assert_eq!(assert_scaled_parity(&broken, "broken"), None);
        // Columns shorter than 4 words are never encoded.
        for n in 0..4 {
            let w: Vec<u64> = (0..n).map(|i| (i as f64).to_bits()).collect();
            assert_eq!(assert_scaled_parity(&w, "short"), None);
        }
        // Deterministic fuzz over mixed decimal magnitudes.
        for seed in 0..400u64 {
            let n = 4 + (mix(seed) % 300) as usize;
            let k = (mix(seed ^ 0xabc) % 10) as usize;
            let w: Vec<u64> = (0..n as u64)
                .map(|i| {
                    let r = mix((seed << 20) | i);
                    let kk = if r.is_multiple_of(53) {
                        (k + 1) % 10
                    } else {
                        k
                    };
                    (((r >> 8) % 1_000_000_007) as i64 - 500_000_000) as f64 / POW10[kk]
                })
                .map(f64::to_bits)
                .collect();
            assert_scaled_parity(&w, &format!("fuzz seed={seed}"));
        }
    }

    #[test]
    fn scaled_dod_kernel_decode_matches_scalar_reference_for_raw_and_wrapping_streams() {
        for k in 0..POW10.len() {
            for order2 in [false, true] {
                let mode = (k as u8) | (u8::from(order2) * SCALED_ORDER2);
                for n in [1usize, 2, 3, 4, 5, 64, 511, 512, 513, 514, 1025, 2000] {
                    for variant in 0..3u64 {
                        let mut stream = vec![mode];
                        for i in 0..n as u64 {
                            let v: i64 = match variant {
                                // Small deltas.
                                0 => (mix(i) % 201) as i64 - 100,
                                // Full-range wrapping deltas.
                                1 => mix(i ^ 0x77) as i64,
                                // Saturating extremes.
                                _ => [i64::MAX, i64::MIN, -1, 1][(i % 4) as usize],
                            };
                            varint(&mut stream, zz_enc(v));
                        }
                        stream.push(0x42);
                        let (mut got, mut want) = (Vec::new(), Vec::new());
                        let r1 = decode_scaled_dod_words(&stream, n, &mut got).unwrap();
                        let r2 = ref_decode_scaled_dod_words(&stream, n, &mut want).unwrap();
                        assert_eq!(r1, r2);
                        assert_eq!(r1, &[0x42]);
                        assert_eq!(got, want, "k={k} order2={order2} n={n} variant={variant}");
                        // Truncated streams are rejected by both, never panic.
                        let cut = &stream[..stream.len() - 2];
                        assert!(decode_scaled_dod_words(cut, n, &mut got).is_err());
                        assert!(ref_decode_scaled_dod_words(cut, n, &mut want).is_err());
                    }
                }
            }
        }
        let mut out = Vec::new();
        assert!(decode_scaled_dod_words(&[], 4, &mut out).is_err());
        assert!(decode_scaled_dod_words(&[0x0a, 0], 4, &mut out).is_err());
        assert!(decode_scaled_dod_words(&[0x20, 0], 1, &mut out).is_err());
    }
}
