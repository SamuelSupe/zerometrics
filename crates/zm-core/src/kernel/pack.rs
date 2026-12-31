//! XOR encoding of regular columns. The mask is shared by all values in a
//! block, so a table shuffle can gather two or four adjacent words at a time.
pub fn pack(out: &mut Vec<u8>, words: &[u64], base: u64, offset: usize, width: usize) {
    assert!((1..=6).contains(&width) && offset <= 8 - width);
    #[cfg(zero_native)]
    // LLVM vectorizes power-of-two widths well. Use the table shuffle
    // for triples and large four-byte buffers.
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
    match width {
        1 => encode::<1>(out, words, base, shift),
        2 => encode::<2>(out, words, base, shift),
        3 => encode::<3>(out, words, base, shift),
        4 => encode::<4>(out, words, base, shift),
        5 => encode::<5>(out, words, base, shift),
        6 => encode::<6>(out, words, base, shift),
        _ => unreachable!(),
    }
}

fn encode<const W: usize>(out: &mut Vec<u8>, words: &[u64], base: u64, shift: usize) {
    let start = out.len();
    out.resize(start + words.len() * W, 0);
    let (chunks, _) = out[start..].as_chunks_mut::<W>();
    for (chunk, &word) in chunks.iter_mut().zip(words) {
        chunk.copy_from_slice(&((word ^ base) >> shift).to_le_bytes()[..W]);
    }
}

#[cfg(zero_native)]
mod native {
    link_leaves!("pack", "pack_wide");

    #[repr(C)]
    struct Params {
        indices: [u8; 16],
        base: [u64; 2],
    }

    unsafe extern "C" {
        fn zm_pack(
            dst: *mut u8,
            bytes: usize,
            src: *const u64,
            stride: usize,
            params: *const Params,
        ) -> usize;
        fn zm_pack_wide(
            dst: *mut u8,
            bytes: usize,
            src: *const u64,
            stride: usize,
            params: *const Params,
        ) -> usize;
    }

    static MASKS: [[[u8; 16]; 8]; 6] = {
        let mut masks = [[[255; 16]; 8]; 6];
        let mut w = 1;
        while w <= 6 {
            let group = if w <= 4 { 4 } else { 2 };
            let mut offset = 0;
            while offset + w <= 8 {
                let mut i = 0;
                while i < group * w {
                    masks[w - 1][offset][i] = (i / w * 8 + offset + i % w) as u8;
                    i += 1;
                }
                offset += 1;
            }
            w += 1;
        }
        masks
    };

    pub(super) fn consume<'a, const GROUP: usize>(
        out: &mut Vec<u8>,
        mut words: &'a [u64],
        base: u64,
        offset: usize,
        width: usize,
    ) -> &'a [u64] {
        const {
            assert!(size_of::<Params>() == 32);
            assert!(GROUP == 2 || GROUP == 4);
        }
        let params = Params {
            indices: MASKS[width - 1][offset],
            base: [base; 2],
        };
        // Stores overlap for narrow words. Allow the entire verified span of
        // the last chunk, but publish only the meaningful bytes of each group.
        let units = 16 / GROUP;
        let limit = 1024 / units;
        out.reserve(words.len() * width + words.len().min(limit) * (units - width) + 16);
        while words.len() >= GROUP {
            let count = words.len().min(limit) & !(GROUP - 1);
            let bytes = count * units;
            let start = out.len();
            let buffer = &mut out.spare_capacity_mut()[..bytes + 16];
            let leaf = if GROUP == 4 {
                called!(PACK);
                zm_pack
            } else {
                called!(PACK_WIDE);
                zm_pack_wide
            };
            // SAFETY: the source has 2*bytes bytes for four-word groups and
            // bytes bytes for two-word groups. The destination is
            // disjoint from both initialized inputs and has bytes+16 bytes.
            let rows = unsafe {
                leaf(
                    buffer.as_mut_ptr().cast(),
                    bytes,
                    words.as_ptr(),
                    GROUP * width,
                    &params,
                )
            };
            assert_eq!(rows, count);
            // SAFETY: each shuffle store covers a complete group of words.
            unsafe {
                out.set_len(start + rows * width);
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
