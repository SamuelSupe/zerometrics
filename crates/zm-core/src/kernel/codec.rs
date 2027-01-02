//! Storage non-PACKED codec kernels: adjacent XOR delta and irregular LEB128 timestamp deltas.
#[cfg(zero_native)]
use super::ffi;
use crate::model::SampleRef;
use anyhow::{Result, bail, ensure};

#[cfg(zero_native)]
fn decode_chunked<T: Copy>(
    src: &[u8],
    dst: &mut [T],
    init: T,
    (min_dst, guard, max_safe): (usize, usize, usize),
    mut call: impl FnMut(*const u8, usize, &T, usize, *mut T) -> i64,
) -> Result<(usize, usize, T)> {
    let (mut pos, mut out_idx, mut cur) = (0usize, 0usize, init);
    if dst.len() >= min_dst && src.len() > guard && super::enabled() {
        while out_idx < dst.len() && src.len().saturating_sub(pos) > guard {
            let (cw, safe) = (
                (dst.len() - out_idx).min(256),
                (src.len() - pos - guard).min(max_safe),
            );
            let p = unsafe {
                call(
                    src.as_ptr().add(pos),
                    safe,
                    &cur,
                    cw * 8,
                    dst.as_mut_ptr().add(out_idx),
                )
            };
            ensure!(p >= 0, "invalid codec stream");
            let (c, wb) = (
                ((p as u64) >> 32) as usize,
                ((p as u64) & 0xffff_ffff) as usize,
            );
            ensure!(
                wb.is_multiple_of(8) && wb / 8 <= cw && c <= src.len() - pos,
                "bad kernel return"
            );
            if wb == 0 {
                break;
            }
            (pos, out_idx, cur) = (pos + c, out_idx + wb / 8, dst[out_idx + wb / 8 - 1]);
        }
    }
    Ok((pos, out_idx, cur))
}
pub fn xor_delta_encode(words: &[u64], out: &mut Vec<u8>) {
    let Some((&first, rest)) = words.split_first() else {
        return;
    };
    out.reserve(
        rest.len()
            .checked_mul(9)
            .and_then(|n| n.checked_add(8))
            .expect("xor overflow"),
    );
    let (base, mut pos, mut prev) = (out.len(), 0, first);
    let spare = out.spare_capacity_mut();
    for &cur in rest {
        let xor = prev ^ cur;
        prev = cur;
        if xor == 0 {
            spare[pos].write(0);
            pos += 1;
        } else {
            let (s, e) = (
                (xor.trailing_zeros() >> 3) as usize,
                8 - (xor.leading_zeros() >> 3) as usize,
            );
            spare[pos].write(((s << 4) | (e - s)) as u8);
            for (d, &b) in spare[pos + 1..pos + 9]
                .iter_mut()
                .zip(&(xor >> (s * 8)).to_le_bytes())
            {
                d.write(b);
            }
            pos += 1 + (e - s);
        }
    }
    unsafe {
        out.set_len(base + pos);
    }
}
pub fn xor_delta_decode(src: &[u8], init_bits: u64, dst: &mut [u64]) -> Result<usize> {
    #[cfg(zero_native)]
    let (pos, mut out_idx, mut bits) =
        decode_chunked(src, dst, init_bits, (16, 8, 2312), |s, sf, c, ob, d| {
            called!(XOR_DELTA_DECODE);
            unsafe { ffi::zm_xor_delta_decode(s, sf, c, ob, d) }
        })?;
    #[cfg(not(zero_native))]
    let (pos, mut out_idx, mut bits) = (0, 0, init_bits);
    let mut data = &src[pos..];
    while out_idx < dst.len() {
        let Some((&desc, rest)) = data.split_first() else {
            bail!("truncated value column")
        };
        data = rest;
        if desc != 0 {
            let (off, w) = ((desc >> 4) as usize, (desc & 15) as usize);
            ensure!(
                w > 0 && w + off <= 8 && data.len() >= w,
                "invalid XOR window"
            );
            let mut bytes = [0u8; 8];
            bytes[off..off + w].copy_from_slice(&data[..w]);
            bits ^= u64::from_le_bytes(bytes);
            data = &data[w..];
        }
        (dst[out_idx], out_idx) = (bits, out_idx + 1);
    }
    Ok(src.len() - data.len())
}
#[inline]
fn read_var_strict(s: &mut &[u8]) -> Result<u64> {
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
pub fn ts_delta_decode(src: &[u8], init_ts: i64, dst: &mut [i64]) -> Result<usize> {
    if dst.is_empty() {
        return Ok(0);
    }
    #[cfg(zero_native)]
    let (pos, out_idx, mut ts) =
        decode_chunked(src, dst, init_ts, (32, 16, 2560), |s, sf, c, ob, d| {
            called!(TS_DELTA_DECODE);
            unsafe { ffi::zm_ts_delta_decode(s, sf, c, ob, d) }
        })?;
    #[cfg(not(zero_native))]
    let (pos, out_idx, mut ts) = (0, 0, init_ts);
    let mut tail = &src[pos..];
    for slot in &mut dst[out_idx..] {
        let next = ts.wrapping_add(read_var_strict(&mut tail)? as i64);
        ensure!(next > ts, "invalid timestamp delta");
        (ts, *slot) = (next, next);
    }
    Ok(src.len() - tail.len())
}
#[inline]
fn push_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
#[cfg(zero_native)]
fn encode_chunked(
    out: &mut Vec<u8>,
    trans: usize,
    (max_chunk, res, max_w): (usize, usize, usize),
    mut f: impl FnMut(usize, usize, *mut u8) -> usize,
) {
    let mut i = 0;
    while i < trans {
        let (chunk, start) = ((trans - i).min(max_chunk), out.len());
        out.reserve(res);
        let w = f(i, chunk, unsafe { out.as_mut_ptr().add(start) });
        assert!(w <= max_w, "varint encode overflow");
        unsafe {
            out.set_len(start + w);
        }
        i += chunk;
    }
}
pub fn ts_delta_encode(ts: &[i64], out: &mut Vec<u8>) {
    if ts.len() < 2 {
        return;
    }
    #[cfg(zero_native)]
    if ts.len() >= 17 && super::enabled() {
        return encode_chunked(out, ts.len() - 1, (256, 2576, 2576), |i, c, dst| {
            called!(TS_DELTA_ENCODE);
            unsafe { ffi::zm_ts_delta_encode(ts.as_ptr().add(i), c * 8, dst) }
        });
    }
    ts.windows(2)
        .for_each(|p| push_varint(out, p[1].wrapping_sub(p[0]) as u64));
}
pub fn sample_ts_delta(samples: &[SampleRef<'_>], out: &mut Vec<u8>) {
    if samples.len() < 2 {
        return;
    }
    #[cfg(zero_native)]
    if samples.len() >= 17 && super::enabled() {
        const {
            assert!(
                size_of::<SampleRef<'_>>() == 32 && std::mem::offset_of!(SampleRef<'_>, ts) == 0
            );
        }
        return encode_chunked(out, samples.len() - 1, (124, 1296, 1270), |i, c, dst| {
            called!(SAMPLE_TS_DELTA);
            unsafe { ffi::zm_sample_ts_delta(samples.as_ptr().add(i).cast(), c * 32, dst) }
        });
    }
    out.reserve((samples.len() - 1).saturating_mul(3));
    samples
        .windows(2)
        .for_each(|p| push_varint(out, p[1].ts.wrapping_sub(p[0].ts) as u64));
}

const NEG_ZERO_BITS: u64 = 0x8000_0000_0000_0000;
const EXP_INF_MASK: u64 = 0x7ff0_0000_0000_0000;
/// `zm_scaled_dod_check` verified domain: finite positive `scale`, `0 <= max_scaled <= 2^53`
/// (keeps every accepted `s as i64` conversion exact); other parameters take the scalar path.
const SCALED_LEAF_MAX: f64 = 9_007_199_254_740_992.0;

/// SCALED_DOD word check: `Some(round(x * scale))` iff it is finite, `|s| <= max_scaled`, and
/// `(s / scale)` round-trips to exactly `bits` (rejects `-0.0`, `±Inf`, and every NaN).
#[inline]
pub fn scale_word(bits: u64, scale: f64, max_scaled: f64) -> Option<i64> {
    if bits == NEG_ZERO_BITS || (bits & EXP_INF_MASK) == EXP_INF_MASK {
        return None;
    }
    let s = (f64::from_bits(bits) * scale).round();
    (s.is_finite() && s.abs() <= max_scaled)
        .then_some(s as i64)
        .filter(|&si| ((si as f64) / scale).to_bits() == bits)
}

/// Appends `scale_word` of every word to `out` and returns `true` iff all words pass.
/// On failure `out` is restored to its original length.
pub fn scaled_dod_check(words: &[u64], scale: f64, max_scaled: f64, out: &mut Vec<i64>) -> bool {
    let base = out.len();
    out.reserve(words.len());
    #[allow(unused_mut)]
    let mut ok = true;
    let leaf = scale.is_finite() && scale > 0.0 && (0.0..=SCALED_LEAF_MAX).contains(&max_scaled);
    let done = if leaf {
        native_chunks!(words.len(), 4, 4, 512, |i, n| {
            let (sp, len) = ([scale, max_scaled], out.len());
            called!(SCALED_DOD_CHECK);
            let v = unsafe {
                ffi::zm_scaled_dod_check(
                    words.as_ptr().add(i),
                    n * 8,
                    sp.as_ptr(),
                    out.as_mut_ptr().add(len),
                )
            };
            ok = v == n * 8;
            if ok {
                unsafe { out.set_len(len + n) };
            }
            ok
        })
    } else {
        0
    };
    if ok {
        for &w in &words[done..] {
            let Some(si) = scale_word(w, scale, max_scaled) else {
                ok = false;
                break;
            };
            out.push(si);
        }
    }
    if !ok {
        out.truncate(base);
    }
    ok
}

/// Appends `deltas.len()` reconstructed words `((acc as f64) / scale).to_bits()`, where `acc`
/// accumulates wrapping first-order deltas (or second-order via `delta` when `order2`).
pub fn scaled_dod_reconstruct(
    deltas: &[i64],
    acc: &mut i64,
    delta: &mut i64,
    scale: f64,
    order2: bool,
    out_words: &mut Vec<u64>,
) {
    out_words.reserve(deltas.len());
    #[allow(unused_mut)]
    let mut st = [*acc, *delta];
    let done = native_chunks!(deltas.len(), 4, 4, 512, |i, n| {
        let len = out_words.len();
        called!(SCALED_DOD_RECONSTRUCT);
        unsafe {
            ffi::zm_scaled_dod_reconstruct(
                deltas.as_ptr().add(i),
                n * 8,
                st.as_mut_ptr(),
                &scale,
                u64::from(order2),
                out_words.as_mut_ptr().add(len),
            );
            out_words.set_len(len + n);
        }
        true
    });
    let [mut a, mut d] = st;
    for &x in &deltas[done..] {
        if order2 {
            d = d.wrapping_add(x);
            a = a.wrapping_add(d);
        } else {
            a = a.wrapping_add(x);
        }
        out_words.push(((a as f64) / scale).to_bits());
    }
    (*acc, *delta) = (a, d);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_encode_decode_and_ts_encode_decode_roundtrip() {
        let mut words = vec![0x4059_0000_0000_0000u64];
        for i in 1..600u64 {
            if i % 9 == 0 {
                words.push(*words.last().unwrap());
            } else {
                words.push(i.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            }
        }
        let mut enc = Vec::new();
        xor_delta_encode(&words, &mut enc);
        let mut exp_enc = Vec::new();
        for pair in words.windows(2) {
            let x = pair[0] ^ pair[1];
            if x == 0 {
                exp_enc.push(0);
            } else {
                let st = (x.trailing_zeros() >> 3) as usize;
                let en = 8 - (x.leading_zeros() >> 3) as usize;
                exp_enc.push(((st << 4) | (en - st)) as u8);
                exp_enc.extend_from_slice(&x.to_le_bytes()[st..en]);
            }
        }
        assert_eq!(enc, exp_enc);
        let mut dec = vec![0u64; words.len() - 1];
        let consumed = xor_delta_decode(&enc, words[0], &mut dec).unwrap();
        assert_eq!(consumed, enc.len());
        assert_eq!(dec, &words[1..]);

        let ts: Vec<i64> = (0..600)
            .map(|i| 1_700_000_000_000 + i * 15000 + (i * 97) % 100000)
            .collect();
        let mut got = Vec::new();
        ts_delta_encode(&ts, &mut got);
        let mut exp = Vec::new();
        for pair in ts.windows(2) {
            let mut v = pair[1].wrapping_sub(pair[0]) as u64;
            while v >= 0x80 {
                exp.push(((v & 0x7f) as u8) | 0x80);
                v >>= 7;
            }
            exp.push(v as u8);
        }
        assert_eq!(got, exp);
    }

    #[test]
    fn sample_ts_delta_and_ts_delta_decode_exhaustive_parity() {
        let delta_sets: &[&[u64]] = &[
            &[1, 17, 63, 127],
            &[14500, 15000, 15500, 16383],
            &[16384, 30000, 60000, 2_097_151],
            &[
                1,
                127,
                128,
                15_000,
                16_384,
                60_000,
                2_097_152,
                268_435_456,
                1 << 35,
                1 << 42,
                1 << 49,
            ],
        ];
        for &ds in delta_sets {
            for n in [
                0usize, 1, 2, 3, 15, 16, 17, 31, 32, 33, 64, 124, 125, 127, 128, 255, 256, 257,
                513, 1025,
            ] {
                let mut cur = -50_000_000_000i64;
                let mut samples = Vec::with_capacity(n);
                let detail_buf = [2u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0, 0, 0];
                for i in 0..n {
                    if i > 0 {
                        cur = cur.wrapping_add(ds[i % ds.len()] as i64);
                    }
                    samples.push(SampleRef {
                        ts: cur,
                        bits: (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15),
                        detail: if i % 3 == 0 { &detail_buf } else { &[] },
                    });
                }
                let mut encoded = Vec::new();
                sample_ts_delta(&samples, &mut encoded);

                // Bit-for-bit match against reference varint encoder.
                let mut expected_enc = Vec::new();
                for pair in samples.windows(2) {
                    let mut v = pair[1].ts.wrapping_sub(pair[0].ts) as u64;
                    while v >= 0x80 {
                        expected_enc.push(((v & 0x7f) as u8) | 0x80);
                        v >>= 7;
                    }
                    expected_enc.push(v as u8);
                }
                assert_eq!(encoded, expected_enc, "encode mismatch n={n}");

                if n >= 1 {
                    // Add trailing non-timestamp bytes (mimicking values following stamps in column).
                    let mut padded = encoded.clone();
                    padded.extend_from_slice(&[0xff; 24]);
                    let mut decoded = vec![0i64; n - 1];
                    let consumed = ts_delta_decode(&padded, samples[0].ts, &mut decoded).unwrap();
                    assert_eq!(consumed, encoded.len(), "consumed mismatch n={n}");
                    let expected_ts: Vec<i64> = samples[1..].iter().map(|s| s.ts).collect();
                    assert_eq!(decoded, expected_ts, "decode mismatch n={n}");

                    // Also test exact unpadded buffer (exercises trailing <=16B Rust tail!).
                    let mut decoded_exact = vec![0i64; n - 1];
                    let consumed_exact =
                        ts_delta_decode(&encoded, samples[0].ts, &mut decoded_exact).unwrap();
                    assert_eq!(consumed_exact, encoded.len());
                    assert_eq!(decoded_exact, expected_ts);
                }
            }
        }
    }

    #[test]
    fn ts_delta_decode_rejects_zero_overflow_truncation_and_matches_wrap_edge() {
        // Zero delta inside SIMD chunk
        let mut src = [0x81u8, 0x01].repeat(40);
        src[16] = 0x80;
        src[17] = 0x00;
        let mut dst = vec![0i64; 40];
        assert!(ts_delta_decode(&src, 1000, &mut dst).is_err());

        // Non-canonical positive delta [0x81, 0x00] == 1 succeeds
        src[16] = 0x81;
        src[17] = 0x00;
        let c = ts_delta_decode(&src, 1000, &mut dst).unwrap();
        assert_eq!(c, 80);
        assert_eq!(dst[8], dst[7] + 1);

        // Signed overflow near i64::MAX rejected both inside SIMD threshold and below it
        let ok_src = [0x82u8, 0x01].repeat(40);
        assert!(ts_delta_decode(&ok_src, i64::MAX - 10, &mut dst).is_err());
        assert!(ts_delta_decode(&ok_src, i64::MAX - 10, &mut dst[..8]).is_err());

        // Exact wrap semantics: i64::MIN.wrapping_add(u64::MAX as i64) == i64::MAX > i64::MIN
        let mut wrap_buf = vec![0xffu8; 9];
        wrap_buf.push(0x01);
        wrap_buf.extend_from_slice(&[0u8; 20]);
        let mut one = [0i64; 1];
        assert_eq!(ts_delta_decode(&wrap_buf, i64::MIN, &mut one).unwrap(), 10);
        assert_eq!(one[0], i64::MAX);

        // 10-byte overflow (b9 == 2 and b9 == 0x80) rejected
        wrap_buf[9] = 0x02;
        assert!(ts_delta_decode(&wrap_buf, i64::MIN, &mut one).is_err());
        wrap_buf[9] = 0x80;
        assert!(ts_delta_decode(&wrap_buf, i64::MIN, &mut one).is_err());

        // Truncated varint rejected
        assert!(ts_delta_decode(&[0x80, 0x80], 0, &mut one).is_err());
        assert!(ts_delta_decode(&ok_src[..79], 0, &mut dst).is_err());
    }
}
