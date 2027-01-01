//! Fixed-width XOR windows on regular timestamps.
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
    pub(super) fn check_layout(self) {
        assert!(
            (1..=4).contains(&self.width)
                && self.offset <= 8 - self.width
                && self.data.len().is_multiple_of(self.width)
        );
    }
    #[allow(unused_mut)]
    pub fn append_values(mut self, out: &mut Vec<u64>) {
        self.check_layout();
        out.reserve(self.data.len() / self.width);
        #[cfg(zero_native)]
        if self.width == 3 && self.data.len() >= 144 && super::byte_shuffle_enabled() {
            self = native::consume_values(self, out);
        }
        self.append_with(out, |p| p[1])
    }
    #[allow(unused_mut)]
    pub fn append(mut self, out: &mut Vec<[u64; 2]>) {
        self.check_layout();
        out.reserve(self.data.len() / self.width);
        #[cfg(zero_native)]
        if self.data.len() >= [256, 512, 288, 384][self.width - 1] && super::byte_shuffle_enabled()
        {
            self = native::consume(self, out);
        }
        self.append_with(out, |p| p)
    }
    pub fn append_with<T>(self, out: &mut Vec<T>, make: impl Fn([u64; 2]) -> T) {
        let w = self.width;
        out.extend(self.data.chunks_exact(w).enumerate().map(|(i, raw)| {
            let mut diff = [0u8; 8];
            diff[..w].copy_from_slice(raw);
            make([
                self.first.wrapping_add(self.step.wrapping_mul(i as u64)),
                self.base ^ (u64::from_le_bytes(diff) << (8 * self.offset)),
            ])
        }));
    }
}

#[cfg(zero_native)]
pub(super) const fn masks<const N: usize, const WIDTHS: usize>() -> [[[u8; N]; 8]; WIDTHS] {
    assert!(N.is_multiple_of(8) && N / 8 * WIDTHS <= 16);
    let (mut masks, mut w) = ([[[255; N]; 8]; WIDTHS], 1);
    while w <= WIDTHS {
        let mut off = 0;
        while off + w <= 8 {
            let mut j = 0;
            while j < N / 8 * w {
                masks[w - 1][off][j / w * 8 + off + j % w] = j as u8;
                j += 1;
            }
            off += 1;
        }
        w += 1;
    }
    masks
}

#[cfg(zero_native)]
pub(super) mod native {
    use super::Packed;
    use crate::kernel::ffi;
    c_abi! {
        struct Params { indices: [u8; 32], time: [u64; 2], step: [u64; 2], base: [u64; 2] }
        struct ValueParams { indices: [u8; 32], base: [u64; 2] }
    }
    pub(in crate::kernel) static MASKS: [[[u8; 32]; 8]; 4] = super::masks();

    fn drain<'a, T>(
        mut col: Packed<'a>,
        out: &mut Vec<T>,
        mut f: impl FnMut(&mut Packed<'a>, *mut T, usize) -> usize,
    ) -> Packed<'a> {
        while col.data.len() >= 96 {
            let (bytes, start) = ((col.data.len() - 16).min(1024) & !15, out.len());
            let n = bytes / 4;
            let w = f(
                &mut col,
                out.spare_capacity_mut()[..n].as_mut_ptr().cast(),
                bytes,
            );
            assert_eq!(w, n * size_of::<T>());
            unsafe {
                out.set_len(start + n);
            }
            col.data = &col.data[n * col.width..];
        }
        col
    }
    pub(super) fn consume_values<'a>(col: Packed<'a>, out: &mut Vec<u64>) -> Packed<'a> {
        const { assert!(size_of::<ValueParams>() == 48) }
        let p = ValueParams {
            indices: MASKS[col.width - 1][col.offset],
            base: [col.base; 2],
        };
        drain(col, out, |c, dst, bytes| {
            called!(UNPACK_VALUES);
            unsafe {
                ffi::zm_unpack_values(
                    dst,
                    bytes,
                    c.data.as_ptr(),
                    4 * c.width,
                    (&raw const p).cast(),
                )
            }
        })
    }
    pub(super) fn consume<'a>(col: Packed<'a>, out: &mut Vec<[u64; 2]>) -> Packed<'a> {
        const { assert!(size_of::<Params>() == 80) }
        let mut p = Params {
            indices: MASKS[col.width - 1][col.offset],
            time: [col.first, col.first.wrapping_add(col.step)],
            step: [col.step.wrapping_mul(2); 2],
            base: [col.base; 2],
        };
        drain(col, out, |c, dst, bytes| {
            called!(UNPACK);
            let w = unsafe {
                ffi::zm_unpack(
                    dst,
                    bytes,
                    c.data.as_ptr(),
                    4 * c.width,
                    (&raw const p).cast(),
                )
            };
            c.first = c
                .first
                .wrapping_add(c.step.wrapping_mul((bytes / 4) as u64));
            p.time = [c.first, c.first.wrapping_add(c.step)];
            w
        })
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
