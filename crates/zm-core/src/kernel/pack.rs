//! Fixed-width XOR column packing.
pub fn pack(out: &mut Vec<u8>, words: &[u64], base: u64, offset: usize, width: usize) {
    assert!((1..=6).contains(&width) && offset <= 8 - width);
    #[cfg(zero_native)]
    let words = if ((width == 3 && words.len() >= 16) || (width == 4 && words.len() >= 2048))
        && super::byte_shuffle_enabled()
    {
        native::consume::<4>(out, words, base, offset, width)
    } else if width >= 5 && words.len() >= 32 && super::byte_shuffle_enabled() {
        native::consume::<2>(out, words, base, offset, width)
    } else {
        words
    };
    let shift = 8 * offset;
    out.reserve(words.len() * width);
    for &w in words {
        out.extend_from_slice(&((w ^ base) >> shift).to_le_bytes()[..width]);
    }
}

#[cfg(zero_native)]
mod native {
    use crate::kernel::ffi;
    c_abi! { struct Params { indices: [u8; 16], base: [u64; 2] } }

    static MASKS: [[[u8; 16]; 8]; 6] = {
        let (mut m, mut w) = ([[[255; 16]; 8]; 6], 1);
        while w <= 6 {
            let (g, mut off) = (if w <= 4 { 4 } else { 2 }, 0);
            while off + w <= 8 {
                let mut i = 0;
                while i < g * w {
                    m[w - 1][off][i] = (i / w * 8 + off + i % w) as u8;
                    i += 1;
                }
                off += 1;
            }
            w += 1;
        }
        m
    };

    pub(super) fn consume<'a, const G: usize>(
        out: &mut Vec<u8>,
        mut words: &'a [u64],
        base: u64,
        off: usize,
        w: usize,
    ) -> &'a [u64] {
        const { assert!(size_of::<Params>() == 32 && (G == 2 || G == 4)) }
        let (params, units) = (
            Params {
                indices: MASKS[w - 1][off],
                base: [base; 2],
            },
            16 / G,
        );
        let limit = 1024 / units;
        out.reserve(words.len() * w + words.len().min(limit) * (units - w) + 16);
        while words.len() >= G {
            let (count, start) = (words.len().min(limit) & !(G - 1), out.len());
            let bytes = count * units;
            let leaf = if G == 4 {
                called!(PACK);
                ffi::zm_pack
            } else {
                called!(PACK_WIDE);
                ffi::zm_pack_wide
            };
            let rows = unsafe {
                leaf(
                    out.spare_capacity_mut()[..bytes + 16].as_mut_ptr().cast(),
                    bytes,
                    words.as_ptr(),
                    G * w,
                    (&raw const params).cast(),
                )
            };
            assert_eq!(rows, count);
            unsafe {
                out.set_len(start + rows * w);
            }
            words = &words[count..];
        }
        words
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encoding_matches_the_storage_format_including_partial_tail_groups() {
        let values: Vec<u64> = (0..2060u64)
            .map(|i| i.wrapping_mul(0xdead_0113_bf19_7537))
            .collect();
        let base = 0x7ff0_0000_0000_0002;
        for width in 1..=6 {
            for offset in 0..=8 - width {
                for n in [
                    0, 1, 2, 3, 4, 7, 15, 16, 17, 19, 30, 31, 64, 129, 255, 256, 257, 513, 1027,
                    2059,
                ] {
                    let mut actual = vec![42; 5];
                    let mut expected = actual.clone();
                    pack(&mut actual, &values[..n], base, offset, width);
                    for w in &values[..n] {
                        expected
                            .extend_from_slice(&(w ^ base).to_le_bytes()[offset..offset + width]);
                    }
                    assert_eq!(actual, expected, "n={n} offset={offset} width={width}");
                }
            }
        }
    }
}
