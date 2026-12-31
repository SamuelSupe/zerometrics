//! Storage non-PACKED codec kernels: adjacent XOR delta decoding and irregular timestamp delta varint encoding.
use anyhow::{Result, bail, ensure};

#[cfg(zero_native)]
link_leaves!("xor_delta_decode", "ts_delta_encode");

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
        let mut v = pair[1].wrapping_sub(pair[0]) as u64;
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
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xor_decode_and_ts_encode_roundtrip() {
        let mut words = vec![0x4059_0000_0000_0000u64];
        for i in 1..600u64 {
            if i % 9 == 0 {
                words.push(*words.last().unwrap());
            } else {
                words.push(i.wrapping_mul(0x9e37_79b9_7f4a_7c15));
            }
        }
        let mut enc = Vec::new();
        for pair in words.windows(2) {
            let x = pair[0] ^ pair[1];
            if x == 0 {
                enc.push(0);
            } else {
                let st = (x.trailing_zeros() >> 3) as usize;
                let en = 8 - (x.leading_zeros() >> 3) as usize;
                enc.push(((st << 4) | (en - st)) as u8);
                enc.extend_from_slice(&x.to_le_bytes()[st..en]);
            }
        }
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
}
