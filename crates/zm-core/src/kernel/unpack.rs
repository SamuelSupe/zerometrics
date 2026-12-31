//! Fixed-width XOR windows on regular timestamps. The variable-width and
//! irregular encodings keep their separate sequential decoder.
#[derive(Clone, Copy)]
pub struct Packed<'a> {
    pub first: u64,
    pub step: u64,
    pub base: u64,
    pub offset: usize,
    pub width: usize,
    pub data: &'a [u8],
}

impl Packed<'_> {
    /// Decode only values when the timestamps remain a first/stride grid.
    pub fn append_values(self, out: &mut Vec<u64>) {
        assert!((1..=4).contains(&self.width) && self.offset <= 8 - self.width);
        assert!(self.data.len().is_multiple_of(self.width));
        out.reserve(self.data.len() / self.width);
        #[cfg(zero_native)]
        // Rust already vectorizes 1, 2 and 4 byte loads. Use a byte shuffle
        // for triples, whose values straddle word boundaries.
        let tail = if self.width == 3 && self.data.len() >= 3 * 48 && super::byte_shuffle_enabled()
        {
            native::consume_values(self, out)
        } else {
            self
        };
        #[cfg(not(zero_native))]
        let tail = self;
        tail.append_with(out, |pair| pair[1])
    }

    /// Append the time/value pairs covered by this slice. Width is 1..=4,
    /// the window fits in eight bytes, and there are no partial input words.
    pub fn append(self, out: &mut Vec<[u64; 2]>) {
        assert!((1..=4).contains(&self.width) && self.offset <= 8 - self.width);
        assert!(self.data.len().is_multiple_of(self.width));
        out.reserve(self.data.len() / self.width);
        #[cfg(zero_native)]
        let tail = if self.data.len() >= [256, 512, 288, 384][self.width - 1]
            && super::byte_shuffle_enabled()
        {
            native::consume(self, out)
        } else {
            self
        };
        #[cfg(not(zero_native))]
        let tail = self;
        tail.append_with(out, |pair| pair)
    }

    pub fn append_with<T>(self, out: &mut Vec<T>, make: impl Fn([u64; 2]) -> T) {
        match self.width {
            1 => self.decode::<1, T>(out, make),
            2 => self.decode::<2, T>(out, make),
            3 => self.decode::<3, T>(out, make),
            4 => self.decode::<4, T>(out, make),
            _ => unreachable!("invalid packed width"),
        }
    }

    fn decode<const W: usize, T>(self, out: &mut Vec<T>, make: impl Fn([u64; 2]) -> T) {
        let (words, remainder) = self.data.as_chunks::<W>();
        debug_assert!(remainder.is_empty());
        out.extend(words.iter().enumerate().map(|(i, raw)| {
            let mut diff = [0; 8];
            diff[..W].copy_from_slice(raw);
            let bits = self.base ^ (u64::from_le_bytes(diff) << (8 * self.offset));
            make([
                self.first.wrapping_add(self.step.wrapping_mul(i as u64)),
                bits,
            ])
        }));
    }
}

// Both TBL and PSHUFB zero the lanes selected by 0xff. A 16-byte load
// covers four narrow XOR deltas or two full-width indexed values.
#[cfg(zero_native)]
pub(super) const fn masks<const N: usize, const WIDTHS: usize>() -> [[[u8; N]; 8]; WIDTHS] {
    assert!(N.is_multiple_of(8) && N / 8 * WIDTHS <= 16);
    let mut masks = [[[255; N]; 8]; WIDTHS];
    let mut width = 1;
    while width <= WIDTHS {
        let mut offset = 0;
        while offset + width <= 8 {
            let mut j = 0;
            while j < N / 8 * width {
                masks[width - 1][offset][j / width * 8 + offset + j % width] = j as u8;
                j += 1;
            }
            offset += 1;
        }
        width += 1;
    }
    masks
}

#[cfg(zero_native)]
pub(super) mod native {
    use super::Packed;

    link_leaves!("unpack", "unpack_values");

    #[repr(C)]
    struct Params {
        indices: [u8; 32],
        time: [u64; 2],
        step: [u64; 2],
        base: [u64; 2],
    }

    #[repr(C)]
    struct ValueParams {
        indices: [u8; 32],
        base: [u64; 2],
    }

    unsafe extern "C" {
        fn zm_unpack_values(
            dst: *mut u64,
            bytes: usize,
            src: *const u8,
            stride: usize,
            params: *const ValueParams,
        ) -> usize;
        fn zm_unpack(
            dst: *mut [u64; 2],
            bytes: usize,
            src: *const u8,
            stride: usize,
            params: *const Params,
        ) -> usize;
    }

    pub(in crate::kernel) static MASKS: [[[u8; 32]; 8]; 4] = super::masks();

    pub(super) fn consume_values<'a>(mut col: Packed<'a>, out: &mut Vec<u64>) -> Packed<'a> {
        const { assert!(size_of::<ValueParams>() == 48) }
        let params = ValueParams {
            indices: MASKS[col.width - 1][col.offset],
            base: [col.base; 2],
        };
        while col.data.len() >= 96 {
            let bytes = (col.data.len() - 16).min(1024) & !15;
            let n = bytes / 4;
            let start = out.len();
            let space = &mut out.spare_capacity_mut()[..n];
            called!(UNPACK_VALUES);
            // SAFETY: at most 1024+16 readable bytes, disjoint inputs and
            // destination, four 64-bit results for each 16-byte budget unit.
            let written = unsafe {
                zm_unpack_values(
                    space.as_mut_ptr().cast(),
                    bytes,
                    col.data.as_ptr(),
                    4 * col.width,
                    &params,
                )
            };
            assert_eq!(written, n * 8);
            // SAFETY: the verified leaf wrote exactly n initialized words.
            unsafe { out.set_len(start + n) };
            col.data = &col.data[n * col.width..];
        }
        col
    }

    pub(super) fn consume<'a>(mut col: Packed<'a>, out: &mut Vec<[u64; 2]>) -> Packed<'a> {
        const {
            assert!(size_of::<Params>() == 80);
        }
        let mut params = Params {
            indices: MASKS[col.width - 1][col.offset],
            time: [col.first, col.first.wrapping_add(col.step)],
            step: [col.step.wrapping_mul(2); 2],
            base: [col.base; 2],
        };
        while col.data.len() >= 96 {
            // Each 16-byte unit permits four output pairs and consumes
            // 4*width input bytes. Keep the declared 16-byte lookahead.
            let bytes = (col.data.len() - 16).min(1024) & !15;
            let n = bytes / 4;
            let start = out.len();
            let space = &mut out.spare_capacity_mut()[..n];
            called!(UNPACK);
            // SAFETY: data has at least bytes+16 bytes. The output slice has
            // 4*bytes bytes, doesn't alias data or params, and bytes<=1024.
            // Both the loop and the output stores use whole groups of four.
            let written = unsafe {
                zm_unpack(
                    space.as_mut_ptr().cast(),
                    bytes,
                    col.data.as_ptr(),
                    4 * col.width,
                    &params,
                )
            };
            assert_eq!(written, n * 16);
            // SAFETY: the leaf initialized exactly these pairs.
            unsafe {
                out.set_len(start + n);
            }
            col.data = &col.data[n * col.width..];
            col.first = col.first.wrapping_add(col.step.wrapping_mul(n as u64));
            params.time = [col.first, col.first.wrapping_add(col.step)];
        }
        col
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arbitrary_xor_windows_restore_exact_bits_and_every_chunk_boundary() {
        let input: Vec<u8> = (0..4 * 2049 + 17).map(|i| (i * 199 + 5) as u8).collect();
        for width in 1..=4 {
            for offset in 0..=8 - width {
                for n in [
                    0, 1, 7, 15, 16, 17, 31, 32, 33, 61, 63, 64, 65, 127, 128, 255, 256, 257, 258,
                    511, 1039, 2049,
                ] {
                    let data = &input[3..3 + n * width];
                    let col = Packed {
                        first: u64::MAX - 113,
                        step: 73,
                        base: super::super::STALE_BITS,
                        offset,
                        width,
                        data,
                    };
                    let mut actual = vec![[42, 43]];
                    col.append(&mut actual);
                    let mut values = vec![43];
                    col.append_values(&mut values);
                    assert!(values.iter().copied().eq(actual.iter().map(|p| p[1])));
                    assert_eq!(actual.len(), n + 1);
                    assert_eq!(actual[0], [42, 43]);
                    for (i, src) in data.chunks(width).enumerate() {
                        let mut bits = col.base.to_le_bytes();
                        for (b, byte) in src.iter().enumerate() {
                            bits[b + offset] ^= byte;
                        }
                        assert_eq!(
                            actual[i + 1],
                            [
                                col.first.wrapping_add(i as u64 * col.step),
                                u64::from_le_bytes(bits)
                            ],
                            "index={i} width={width} offset={offset} n={n}"
                        );
                    }
                }
            }
        }
    }
}
