//! Storage non-PACKED codec kernels: adjacent XOR delta encode/decode and irregular
//! LEB128 timestamp delta encode/decode (including zero-copy `SampleRef` stride-32 encoding).
use crate::model::SampleRef;
use anyhow::{Result, bail, ensure};

#[cfg(zero_native)]
link_leaves!(
    "xor_delta_decode",
    "ts_delta_encode",
    "ts_delta_decode",
    "sample_ts_delta",
);

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_xor_delta_decode(
        src: *const u8,
        src_safe_end: usize,
        init_bits: *const u64,
        out_bytes: usize,
        dst: *mut u64,
    ) -> i64;
    fn zm_ts_delta_encode(ts: *const i64, bytes: usize, dst: *mut u8) -> usize;
    fn zm_ts_delta_decode(
        src: *const u8,
        src_safe_end: usize,
        init_ts: *const i64,
        out_bytes: usize,
        dst: *mut i64,
    ) -> i64;
    fn zm_sample_ts_delta(samples: *const u8, bytes: usize, dst: *mut u8) -> usize;
}

/// Encode adjacent XOR deltas of `words` (length >= 2) into `out` without zero-filling slack.
/// Pure Rust: serial 1..9B variable-width packing has no SIMD width parallelism and benchmarks
/// showed LLVM's `spare_capacity_mut` loop matches or beats a Zerolang leaf after FFI/chunking.
pub fn xor_delta_encode(words: &[u64], out: &mut Vec<u8>) {
    let transitions = words.len().saturating_sub(1);
    if transitions == 0 {
        return;
    }
    let Some(reserve_bytes) = transitions.checked_mul(9).and_then(|n| n.checked_add(8)) else {
        panic!("xor_delta_encode capacity overflow");
    };
    out.reserve(reserve_bytes);
    let base_len = out.len();
    let spare = out.spare_capacity_mut();
    let mut pos = 0usize;
    let mut prev = words[0];
    for &cur in &words[1..] {
        let xor = prev ^ cur;
        prev = cur;
        if xor == 0 {
            spare[pos].write(0);
            pos += 1;
        } else {
            let start = (xor.trailing_zeros() >> 3) as usize;
            let end = 8 - (xor.leading_zeros() >> 3) as usize;
            let w = end - start;
            spare[pos].write(((start << 4) | w) as u8);
            let shifted = (xor >> (start * 8)).to_le_bytes();
            for (dst, &byte) in spare[pos + 1..pos + 9].iter_mut().zip(&shifted) {
                dst.write(byte);
            }
            pos += 1 + w;
        }
    }
    debug_assert!(pos <= transitions * 9);
    // SAFETY: every byte in `[0..pos]` was initialized via `MaybeUninit::write` above,
    // and `pos <= transitions * 9 < reserve_bytes <= spare.len()`.
    unsafe { out.set_len(base_len + pos) };
}

/// Decode `count` adjacent-XOR encoded value words following `init_bits` into `dst`.
/// Returns the exact number of input bytes consumed from `src`.
pub fn xor_delta_decode(src: &[u8], init_bits: u64, dst: &mut [u64]) -> Result<usize> {
    #[cfg(not(zero_native))]
    let pos = 0usize;
    #[cfg(zero_native)]
    let mut pos = 0usize;
    let mut out_idx = 0usize;
    let mut bits = init_bits;
    #[cfg(zero_native)]
    if dst.len() >= 16 && src.len() >= 16 && super::enabled() {
        while out_idx < dst.len() && src.len().saturating_sub(pos) >= 9 {
            let chunk_words = (dst.len() - out_idx).min(256);
            let safe_end = (src.len() - pos - 8).min(2312);
            if safe_end == 0 {
                break;
            }
            called!(XOR_DELTA_DECODE);
            // SAFETY: leaf only reads `[pos, pos + safe_end + 8)` which stays inside `src`,
            // and writes up to `chunk_words * 8 <= 2048` bytes into disjoint `dst[out_idx..]`.
            let packed = unsafe {
                zm_xor_delta_decode(
                    src.as_ptr().add(pos),
                    safe_end,
                    &bits,
                    chunk_words * 8,
                    dst.as_mut_ptr().add(out_idx),
                )
            };
            if packed < 0 {
                bail!("invalid XOR window");
            }
            let packed = packed as u64;
            let consumed = (packed >> 32) as usize;
            let written_bytes = (packed & 0xffff_ffff) as usize;
            ensure!(
                written_bytes.is_multiple_of(8)
                    && written_bytes / 8 <= chunk_words
                    && consumed <= src.len() - pos,
                "invalid XOR decoder kernel return"
            );
            let written_words = written_bytes / 8;
            if written_words == 0 {
                break;
            }
            pos += consumed;
            out_idx += written_words;
            bits = dst[out_idx - 1];
        }
    }
    let mut data = &src[pos..];
    while out_idx < dst.len() {
        let Some((&desc, rest)) = data.split_first() else {
            bail!("truncated value column");
        };
        data = rest;
        if desc != 0 {
            let offset = (desc >> 4) as usize;
            let width = (desc & 15) as usize;
            ensure!(
                width > 0 && width + offset <= 8 && data.len() >= width,
                "invalid XOR window"
            );
            if data.len() >= 8 {
                let raw = u64::from_le_bytes(data[..8].try_into().unwrap());
                let mask = u64::MAX >> (64 - width * 8);
                bits ^= (raw & mask) << (offset * 8);
            } else {
                let mut bytes = [0u8; 8];
                bytes[offset..offset + width].copy_from_slice(&data[..width]);
                bits ^= u64::from_le_bytes(bytes);
            }
            data = &data[width..];
        }
        dst[out_idx] = bits;
        out_idx += 1;
    }
    Ok(src.len() - data.len())
}

#[inline]
fn read_var_strict(s: &mut &[u8]) -> Result<u64> {
    let mut v = 0u64;
    for i in 0..10 {
        let Some((&b, tail)) = s.split_first() else {
            bail!("truncated integer");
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

#[inline]
fn ts_delta_decode_rust(src: &[u8], mut ts: i64, dst: &mut [i64]) -> Result<usize> {
    let mut pos = 0usize;
    let mut out_idx = 0usize;
    let safe_end = src.len().saturating_sub(10);
    while out_idx < dst.len() && pos < safe_end {
        if dst.len() - out_idx >= 4 && ts <= i64::MAX - 65536 {
            let w = u64::from_le_bytes(src[pos..pos + 8].try_into().unwrap());
            if (w & 0x8080_8080_8080_8080) == 0x0080_0080_0080_0080 {
                let d0 = ((w & 0x7f) | ((w & 0x7f00) >> 1)) as i64;
                let d1 = (((w >> 16) & 0x7f) | (((w >> 16) & 0x7f00) >> 1)) as i64;
                let d2 = (((w >> 32) & 0x7f) | (((w >> 32) & 0x7f00) >> 1)) as i64;
                let d3 = (((w >> 48) & 0x7f) | (((w >> 48) & 0x7f00) >> 1)) as i64;
                if d0 > 0 && d1 > 0 && d2 > 0 && d3 > 0 {
                    let t0 = ts + d0;
                    let t1 = t0 + d1;
                    let t2 = t1 + d2;
                    let t3 = t2 + d3;
                    dst[out_idx] = t0;
                    dst[out_idx + 1] = t1;
                    dst[out_idx + 2] = t2;
                    dst[out_idx + 3] = t3;
                    ts = t3;
                    pos += 8;
                    out_idx += 4;
                    continue;
                }
            }
        }
        let w = u64::from_le_bytes(src[pos..pos + 8].try_into().unwrap());
        let (delta, adv) = if (w & 0x80) == 0 {
            (w & 0x7f, 1usize)
        } else if (w & 0x8000) == 0 {
            ((w & 0x7f) | ((w & 0x7f00) >> 1), 2)
        } else if (w & 0x80_0000) == 0 {
            ((w & 0x7f) | ((w & 0x7f00) >> 1) | ((w & 0x7f_0000) >> 2), 3)
        } else if (w & 0x8000_0000) == 0 {
            (
                (w & 0x7f)
                    | ((w & 0x7f00) >> 1)
                    | ((w & 0x7f_0000) >> 2)
                    | ((w & 0x7f00_0000) >> 3),
                4,
            )
        } else {
            let mut s = &src[pos..];
            let before = s.len();
            let d = read_var_strict(&mut s)?;
            (d, before - s.len())
        };
        let next = ts.wrapping_add(delta as i64);
        ensure!(next > ts, "invalid timestamp delta");
        ts = next;
        dst[out_idx] = ts;
        pos += adv;
        out_idx += 1;
    }
    let mut tail = &src[pos..];
    while out_idx < dst.len() {
        let Some((&b0, r0)) = tail.split_first() else {
            bail!("truncated integer");
        };
        let delta = if b0 < 0x80 {
            tail = r0;
            u64::from(b0)
        } else if let Some((&b1, r1)) = r0.split_first()
            && b1 < 0x80
        {
            tail = r1;
            u64::from(b0 & 0x7f) | (u64::from(b1) << 7)
        } else {
            read_var_strict(&mut tail)?
        };
        let next = ts.wrapping_add(delta as i64);
        ensure!(next > ts, "invalid timestamp delta");
        ts = next;
        dst[out_idx] = ts;
        out_idx += 1;
    }
    Ok(src.len() - tail.len())
}

/// Decode `dst.len()` LEB128 irregular timestamp deltas starting after `init_ts` into `dst`,
/// enforcing strict signed monotonicity (`ts.wrapping_add(delta as i64) > ts`).
/// Returns the exact number of input bytes consumed from `src`.
pub fn ts_delta_decode(src: &[u8], init_ts: i64, dst: &mut [i64]) -> Result<usize> {
    if dst.is_empty() {
        return Ok(0);
    }
    #[cfg(not(zero_native))]
    let pos = 0usize;
    #[cfg(zero_native)]
    let mut pos = 0usize;
    #[cfg(not(zero_native))]
    let out_idx = 0usize;
    #[cfg(zero_native)]
    let mut out_idx = 0usize;
    #[cfg(not(zero_native))]
    let ts = init_ts;
    #[cfg(zero_native)]
    let mut ts = init_ts;

    #[cfg(zero_native)]
    if dst.len() >= 32 && src.len() > 16 && super::enabled() {
        while out_idx < dst.len() && src.len().saturating_sub(pos) > 16 {
            let chunk = (dst.len() - out_idx).min(256);
            let safe_end = (src.len() - pos - 16).min(2560);
            if safe_end == 0 {
                break;
            }
            called!(TS_DELTA_DECODE);
            // SAFETY: leaf reads only `[pos, pos + safe_end + 16)` inside `src`, reads 8B from `&ts`,
            // and writes only `written_bytes <= chunk * 8 <= 2048` bytes into disjoint `dst[out_idx..]`.
            let packed = unsafe {
                zm_ts_delta_decode(
                    src.as_ptr().add(pos),
                    safe_end,
                    &ts,
                    chunk * 8,
                    dst.as_mut_ptr().add(out_idx),
                )
            };
            if packed < 0 {
                bail!("invalid timestamp delta");
            }
            let packed = packed as u64;
            let consumed = (packed >> 32) as usize;
            let written_bytes = (packed & 0xffff_ffff) as usize;
            ensure!(
                written_bytes.is_multiple_of(8)
                    && written_bytes / 8 <= chunk
                    && consumed <= src.len() - pos,
                "invalid timestamp decoder kernel return"
            );
            let written_words = written_bytes / 8;
            if written_words == 0 {
                break;
            }
            pos += consumed;
            out_idx += written_words;
            ts = dst[out_idx - 1];
        }
    }
    if out_idx < dst.len() {
        let tail_consumed = ts_delta_decode_rust(&src[pos..], ts, &mut dst[out_idx..])?;
        return Ok(pos + tail_consumed);
    }
    Ok(pos)
}

#[inline]
fn push_varint_fast(out: &mut Vec<u8>, mut v: u64) {
    if v < 0x80 {
        out.push(v as u8);
    } else if v < 0x4000 {
        out.push(((v & 0x7f) as u8) | 0x80);
        out.push((v >> 7) as u8);
    } else if v < 0x20_0000 {
        out.push(((v & 0x7f) as u8) | 0x80);
        out.push((((v >> 7) & 0x7f) as u8) | 0x80);
        out.push((v >> 14) as u8);
    } else {
        while v >= 0x80 {
            out.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }
}

/// Encode adjacent unsigned deltas of `ts` (length >= 2) as LEB128 varints into `out`.
pub fn ts_delta_encode(ts: &[i64], out: &mut Vec<u8>) {
    if ts.len() < 2 {
        return;
    }
    #[cfg(not(zero_native))]
    let i = 0usize;
    #[cfg(zero_native)]
    let mut i = 0usize;
    #[cfg(zero_native)]
    if ts.len() >= 17 && super::enabled() {
        let transitions = ts.len() - 1;
        while i < transitions {
            let chunk = (transitions - i).min(256);
            out.reserve(2576);
            let start = out.len();
            called!(TS_DELTA_ENCODE);
            // SAFETY: `ts[i..i+chunk+1]` has `chunk*8 + 8` readable bytes (chunk*8 <= 2048);
            // `out` has 2576 bytes of disjoint spare capacity.
            let written = unsafe {
                zm_ts_delta_encode(ts.as_ptr().add(i), chunk * 8, out.as_mut_ptr().add(start))
            };
            assert!(written <= 2576, "ts_delta_encode output exceeded capacity");
            // SAFETY: leaf initialized `[start..start+written]` where `written <= 2576`.
            unsafe { out.set_len(start + written) };
            i += chunk;
        }
        return;
    }
    for pair in ts[i..].windows(2) {
        push_varint_fast(out, pair[1].wrapping_sub(pair[0]) as u64);
    }
}

/// Zero-copy stride-32 `SampleRef` irregular timestamp delta LEB128 encoder.
/// Reads `SampleRef::ts` directly at byte offset 0 without allocating an intermediate `Vec<i64>`.
pub fn sample_ts_delta(samples: &[SampleRef<'_>], out: &mut Vec<u8>) {
    if samples.len() < 2 {
        return;
    }
    #[cfg(zero_native)]
    if samples.len() >= 17 && super::enabled() {
        const {
            assert!(size_of::<SampleRef<'_>>() == 32);
            assert!(std::mem::offset_of!(SampleRef<'_>, ts) == 0);
        }
        let transitions = samples.len() - 1;
        let mut i = 0usize;
        while i < transitions {
            // Multiple of 4 (124 * 32 = 3968 <= 4064; 125 * 32 = 4000 <= 4096) keeps
            // every full chunk 100% inside the 4-wide batch path.
            let chunk = (transitions - i).min(124);
            out.reserve(1296);
            let start = out.len();
            called!(SAMPLE_TS_DELTA);
            // SAFETY: `samples[i..=i+chunk]` has `(chunk + 1) * 32 <= 4000` readable bytes,
            // only reading `ts` at offset 0 of each 32-byte `SampleRef`; `out` has 1296 bytes
            // of disjoint spare capacity (`124 * 10 + 16 = 1256 <= 1296`).
            let written = unsafe {
                zm_sample_ts_delta(
                    samples.as_ptr().add(i).cast(),
                    chunk * 32,
                    out.as_mut_ptr().add(start),
                )
            };
            assert!(written <= 1270, "sample_ts_delta output exceeded capacity");
            // SAFETY: leaf initialized `[start..start+written]` where `written <= 1270 <= 1296`.
            unsafe { out.set_len(start + written) };
            i += chunk;
        }
        return;
    }
    out.reserve((samples.len() - 1).saturating_mul(3));
    let mut prev = samples[0].ts;
    for p in &samples[1..] {
        push_varint_fast(out, p.ts.wrapping_sub(prev) as u64);
        prev = p.ts;
    }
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
