//! Seekable XOR columns: index 0 is base, subsequent indices are fixed-width XOR deltas.
use super::{FloatFlags, Packed};
use std::ops::Range;

#[derive(Clone, Copy, PartialEq)]
pub enum Stat {
    Min,
    Max,
    Sum,
}
pub struct Reduction {
    pub min: f64,
    pub max: f64,
    pub sum: f64,
}
pub fn enabled() -> bool {
    #[cfg(zero_native)]
    return super::byte_shuffle_enabled();
    #[cfg(not(zero_native))]
    false
}

impl Packed<'_> {
    #[inline]
    pub fn word(self, i: usize) -> u64 {
        if i == 0 {
            return self.base;
        }
        let mut b = [0u8; 8];
        b[..self.width].copy_from_slice(&self.data[(i - 1) * self.width..i * self.width]);
        self.base ^ (u64::from_le_bytes(b) << (self.offset * 8))
    }
    pub fn classify(self) -> Option<(FloatFlags, bool)> {
        #[cfg(zero_native)]
        if enabled() {
            return native::classify(self);
        }
        None
    }
    pub fn bins(self, range: Range<usize>, width: usize, op: Stat, out: &mut Vec<f64>) {
        self.check_layout();
        assert!(range.start <= range.end && range.end <= self.data.len() / self.width + 1);
        assert!((1..=1024).contains(&width) && range.len().is_multiple_of(width));
        out.clear();
        out.reserve(range.len() / width);
        let pick = |r: Reduction| match op {
            Stat::Min => r.min,
            Stat::Max => r.max,
            Stat::Sum => r.sum,
        };
        let mut i = range.start;
        if i == 0 && !range.is_empty() {
            out.push(pick(self.reduce(0..width)));
            i = width;
        }
        #[cfg(zero_native)]
        if enabled() && i < range.end {
            i = native::bins(self, i..range.end, width, op, out);
        }
        while i < range.end {
            out.push(pick(self.reduce(i..i + width)));
            i += width;
        }
    }
    pub fn reduce(self, range: Range<usize>) -> Reduction {
        self.check_layout();
        assert!(range.start <= range.end && range.end <= self.data.len() / self.width + 1);
        let (mut r, mut i) = if range.start == 0 && range.end != 0 {
            let f = f64::from_bits(self.base);
            (
                Reduction {
                    min: f,
                    max: f,
                    sum: f,
                },
                1,
            )
        } else {
            (
                Reduction {
                    min: f64::INFINITY,
                    max: f64::NEG_INFINITY,
                    sum: 0.,
                },
                range.start,
            )
        };
        #[cfg(zero_native)]
        if enabled() && range.end.saturating_sub(i) >= 8 {
            i = native::reduce(self, i..range.end, &mut r);
        }
        while i < range.end {
            let f = f64::from_bits(self.word(i));
            (r.min, r.max, r.sum, i) = (r.min.min(f), r.max.max(f), r.sum + f, i + 1);
        }
        r
    }
}

#[cfg(zero_native)]
mod native {
    use super::*;
    use crate::kernel::{ffi, unpack::native::MASKS};
    c_abi! {
        struct Flags { indices: [u8; 32], base: [u64; 2], previous: [u64; 2], limit: [u64; 2], exceptional: [u64; 2], inversion: [u64; 2], inexact: [u64; 2] }
        struct Stats { indices: [u8; 32], base: [u64; 2], min: [f64; 2], max: [f64; 2], sum: [f64; 2] }
        struct BinArgs { indices: [u8; 32], base: [u64; 2], tail_indices: [u8; 32], tail_base: [u64; 4], min: [f64; 2], max: [f64; 2] }
    }
    type Bin = [[f64; 2]; 3];
    const _: () = assert!(
        size_of::<Flags>() == 128
            && size_of::<Stats>() == 96
            && size_of::<BinArgs>() == 144
            && size_of::<Bin>() == 48
    );

    #[inline]
    fn scan(
        c: Packed<'_>,
        range: Range<usize>,
        mut consume: impl FnMut(*const u8, usize, usize),
    ) -> usize {
        assert!(
            (1..=4).contains(&c.width)
                && c.offset <= 8 - c.width
                && range.start > 0
                && range.end <= c.data.len() / c.width + 1
        );
        let mut i = range.start;
        while i + 4 <= range.end {
            let data = &c.data[(i - 1) * c.width..];
            let bytes = data
                .len()
                .saturating_sub(16)
                .min(4080)
                .min((range.end - i) * 4)
                & !15;
            if bytes == 0 {
                break;
            }
            consume(data.as_ptr(), bytes, 4 * c.width);
            i += bytes / 4;
        }
        i
    }

    pub(super) fn classify(c: Packed<'_>) -> Option<(FloatFlags, bool)> {
        c.check_layout();
        let len = c.data.len() / c.width + 1;
        let bound = ((1u64 << 53) / len as u64) as f64;
        let mut st = Flags {
            indices: MASKS[c.width - 1][c.offset],
            base: [c.base; 2],
            previous: [c.base; 2],
            limit: [bound.to_bits() << 1; 2],
            exceptional: [0; 2],
            inversion: [0; 2],
            inexact: [0; 2],
        };
        let done = scan(c, 1..len, |src, bytes, stride| {
            called!(PACKED_FLAGS);
            unsafe { ffi::zm_packed_flags(src, bytes, (&raw mut st).cast(), stride) };
        });
        if st.exceptional != [0; 2] {
            return None;
        }
        let (mut prev, mut ordered, mut exact) =
            (st.previous[1], st.inversion == [0; 2], st.inexact == [0; 2]);
        for i in std::iter::once(0).chain(done..len) {
            let (word, f) = (c.word(i), f64::from_bits(c.word(i)));
            if word != 0 && !f.is_normal() {
                return None;
            }
            exact &= f.abs() <= bound && f.trunc() == f;
            if i != 0 {
                ordered &= prev <= word;
                prev = word;
            }
        }
        Some((
            FloatFlags {
                ascending: ordered && prev >> 63 == 0,
                vector_extrema: true,
            },
            exact,
        ))
    }

    pub(super) fn bins(
        c: Packed<'_>,
        range: Range<usize>,
        width: usize,
        op: Stat,
        out: &mut Vec<f64>,
    ) -> usize {
        use std::mem::MaybeUninit;
        assert!((1..=4).contains(&c.width) && c.offset <= 8 - c.width);
        let (indices, tail) = (MASKS[c.width - 1][c.offset], (width - 1) % 4 + 1);
        let mut args = BinArgs {
            indices,
            base: [c.base; 2],
            tail_indices: indices,
            tail_base: [c.base; 4],
            min: [f64::INFINITY; 2],
            max: [f64::NEG_INFINITY; 2],
        };
        for lane in tail..4 {
            let bytes = &mut args.tail_indices[lane * 8..lane * 8 + 8];
            if op == Stat::Sum {
                bytes.fill(255);
                args.tail_base[lane] = 0;
            } else {
                bytes.copy_from_slice(&indices[..8]);
            }
        }
        let (bin_bytes, last) = (width * c.width, tail * c.width);
        let stride = (4 * c.width)
            | if cfg!(target_arch = "x86_64") {
                last << 8
            } else {
                0
            };
        let (mut result, mut i) = ([MaybeUninit::<Bin>::uninit(); 44], range.start);
        while i < range.end {
            let data = &c.data[(i - 1) * c.width..];
            let n = ((range.end - i) / width)
                .min(42)
                .min(data.len().saturating_sub(16).min(4080) / bin_bytes);
            if n == 0 {
                break;
            }
            called!(PACKED_BINS);
            let w = unsafe {
                ffi::zm_packed_bins(
                    data.as_ptr(),
                    n * bin_bytes,
                    result.as_mut_ptr().cast(),
                    (&raw const args).cast(),
                    width.div_ceil(4),
                    stride,
                    #[cfg(target_arch = "aarch64")]
                    last,
                )
            };
            assert_eq!(w, n * size_of::<Bin>());
            for b in &result[..n] {
                let b = unsafe { b.assume_init_ref() };
                out.push(match op {
                    Stat::Min => b[0][0].min(b[0][1]),
                    Stat::Max => b[1][0].max(b[1][1]),
                    Stat::Sum => b[2][0] + b[2][1],
                });
            }
            i += n * width;
        }
        i
    }

    pub(super) fn reduce(c: Packed<'_>, range: Range<usize>, r: &mut Reduction) -> usize {
        let mut st = Stats {
            indices: MASKS[c.width - 1][c.offset],
            base: [c.base; 2],
            min: [r.min; 2],
            max: [r.max; 2],
            sum: [r.sum, 0.],
        };
        let done = scan(c, range, |src, bytes, stride| {
            called!(PACKED_REDUCE);
            unsafe { ffi::zm_packed_reduce(src, bytes, (&raw mut st).cast(), stride) };
        });
        (r.min, r.max, r.sum) = (
            st.min[0].min(st.min[1]),
            st.max[0].max(st.max[1]),
            st.sum[0] + st.sum[1],
        );
        done
    }
}
