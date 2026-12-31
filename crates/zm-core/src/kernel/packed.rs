//! Seekable XOR columns. Index zero is the uncompressed base. All other
//! indices refer to deltas against it, including when a query clips the grid.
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
    /// Only valid for columns certified by the exact integer bound.
    pub sum: f64,
}

impl Reduction {
    fn select(&self, op: Stat) -> f64 {
        match op {
            Stat::Min => self.min,
            Stat::Max => self.max,
            Stat::Sum => self.sum,
        }
    }
}

pub fn enabled() -> bool {
    #[cfg(zero_native)]
    {
        super::byte_shuffle_enabled()
    }
    #[cfg(not(zero_native))]
    {
        false
    }
}

impl Packed<'_> {
    #[inline]
    pub fn word(self, i: usize) -> u64 {
        if i == 0 {
            return self.base;
        }
        let p = &self.data[(i - 1) * self.width..];
        let diff = match self.width {
            1 => p[0] as u32,
            2 => u16::from_le_bytes([p[0], p[1]]) as u32,
            3 => u32::from_le_bytes([p[0], p[1], p[2], 0]),
            4 => u32::from_le_bytes(p[..4].try_into().unwrap()),
            _ => unreachable!("validated XOR width"),
        };
        self.base ^ ((diff as u64) << (self.offset * 8))
    }

    /// None requests the full scalar classification. Special values are
    /// never silently accepted by this shortcut.
    pub fn classify(self) -> Option<(FloatFlags, bool)> {
        #[cfg(zero_native)]
        if enabled() {
            return native::classify(self);
        }
        None
    }

    /// Reduce consecutive whole bins without expanding the column. The first
    /// bin may include the unpacked base. A final short read uses reduce().
    pub fn bins(self, range: Range<usize>, width: usize, op: Stat, out: &mut Vec<f64>) {
        assert!((1..=4).contains(&self.width) && self.offset <= 8 - self.width);
        assert!(self.data.len().is_multiple_of(self.width));
        assert!(range.start <= range.end && range.end <= self.data.len() / self.width + 1);
        assert!((1..=1024).contains(&width) && range.len().is_multiple_of(width));
        out.clear();
        out.reserve(range.len() / width);
        let mut i = range.start;
        if i == 0 && !range.is_empty() {
            out.push(self.reduce(0..width).select(op));
            i = width;
        }
        #[cfg(zero_native)]
        if enabled() && i < range.end {
            i = native::bins(self, i..range.end, width, op, out);
        }
        while i < range.end {
            out.push(self.reduce(i..i + width).select(op));
            i += width;
        }
    }

    pub fn reduce(self, range: Range<usize>) -> Reduction {
        assert!((1..=4).contains(&self.width) && self.offset <= 8 - self.width);
        assert!(self.data.len().is_multiple_of(self.width));
        assert!(range.start <= range.end && range.end <= self.data.len() / self.width + 1);
        let mut r = Reduction {
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            sum: 0.,
        };
        let mut i = range.start;
        if i == 0 && range.end != 0 {
            let f = f64::from_bits(self.base);
            r = Reduction {
                min: f,
                max: f,
                sum: f,
            };
            i = 1;
        }
        #[cfg(zero_native)]
        if enabled() && range.end.saturating_sub(i) >= 8 {
            i = native::reduce(self, i..range.end, &mut r);
        }
        while i < range.end {
            let f = f64::from_bits(self.word(i));
            r.min = r.min.min(f);
            r.max = r.max.max(f);
            r.sum += f;
            i += 1;
        }
        r
    }
}

#[cfg(zero_native)]
mod native {
    use super::*;
    use crate::kernel::unpack::native::MASKS;

    link_leaves!("packed_flags", "packed_reduce", "packed_bins");

    #[repr(C)]
    struct Flags {
        indices: [u8; 32],
        base: [u64; 2],
        previous: [u64; 2],
        limit: [u64; 2],
        exceptional: [u64; 2],
        inversion: [u64; 2],
        inexact: [u64; 2],
    }

    #[repr(C)]
    struct Stats {
        indices: [u8; 32],
        base: [u64; 2],
        min: [f64; 2],
        max: [f64; 2],
        sum: [f64; 2],
    }

    #[repr(C)]
    struct BinArgs {
        indices: [u8; 32],
        base: [u64; 2],
        tail_indices: [u8; 32],
        tail_base: [u64; 4],
        min: [f64; 2],
        max: [f64; 2],
    }

    type Bin = [[f64; 2]; 3];

    const _: () = {
        assert!(size_of::<Flags>() == 128);
        assert!(size_of::<Stats>() == 96);
        assert!(size_of::<BinArgs>() == 144 && size_of::<Bin>() == 48);
    };

    unsafe extern "C" {
        fn zm_packed_flags(src: *const u8, bytes: usize, state: *mut Flags, stride: usize);
        fn zm_packed_reduce(src: *const u8, bytes: usize, state: *mut Stats, stride: usize);
        fn zm_packed_bins(
            src: *const u8,
            bytes: usize,
            dst: *mut Bin,
            args: *const BinArgs,
            groups: usize,
            stride: usize,
            #[cfg(target_arch = "aarch64")] last: usize,
        ) -> usize;
    }

    /// A 16-byte shuffle load consumes 4*width bytes. Reserve the full lookahead
    /// from the actual backing slice, even at the last group of a clipped window.
    #[inline]
    fn scan(
        c: Packed<'_>,
        range: Range<usize>,
        mut consume: impl FnMut(*const u8, usize, usize),
    ) -> usize {
        assert!((1..=4).contains(&c.width) && c.offset <= 8 - c.width);
        let mut i = range.start;
        assert!(i > 0 && range.end <= c.data.len() / c.width + 1);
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
        assert!((1..=4).contains(&c.width) && c.offset <= 8 - c.width);
        assert!(c.data.len().is_multiple_of(c.width));
        let len = c.data.len() / c.width + 1;
        let bound = ((1u64 << 53) / len as u64) as f64;
        let mut state = Flags {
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
            // SAFETY: scan guarantees the input span and stride. The 128-byte
            // state is disjoint and carries the last comparison between calls.
            unsafe { zm_packed_flags(src, bytes, &mut state, stride) }
        });
        if state.exceptional != [0; 2] {
            return None;
        }
        let mut previous = state.previous[1];
        let mut ordered = state.inversion == [0; 2];
        let mut exact = state.inexact == [0; 2];
        for i in std::iter::once(0).chain(done..len) {
            let word = c.word(i);
            let f = f64::from_bits(word);
            if word != 0 && !f.is_normal() {
                return None;
            }
            exact &= f.abs() <= bound && f.trunc() == f;
            if i != 0 {
                ordered &= previous <= word;
                previous = word;
            }
        }
        Some((
            FloatFlags {
                ascending: ordered && previous >> 63 == 0,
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
        let indices = MASKS[c.width - 1][c.offset];
        let tail = (width - 1) % 4 + 1;
        let mut args = BinArgs {
            indices,
            base: [c.base; 2],
            tail_indices: indices,
            tail_base: [c.base; 4],
            min: [f64::INFINITY; 2],
            max: [f64::NEG_INFINITY; 2],
        };
        for lane in tail..4 {
            // Extend the last group with a neutral value for the requested
            // statistic. A duplicate is neutral for both extrema.
            let bytes = &mut args.tail_indices[lane * 8..lane * 8 + 8];
            if op == Stat::Sum {
                bytes.fill(255);
                args.tail_base[lane] = 0;
            } else {
                bytes.copy_from_slice(&indices[..8]);
            }
        }
        let bin_bytes = width * c.width;
        let stride = 4 * c.width;
        let last = tail * c.width;
        // SysV x86_64 passes six integer arguments in registers. Both byte
        // strides are in 1..=16, so the high byte can carry the last group.
        #[cfg(target_arch = "x86_64")]
        let stride = stride | (last << 8);
        let mut result = [MaybeUninit::<Bin>::uninit(); 44];
        let mut i = range.start;
        while i < range.end {
            let data = &c.data[(i - 1) * c.width..];
            let n = ((range.end - i) / width)
                .min(42)
                .min(data.len().saturating_sub(16).min(4080) / bin_bytes);
            if n == 0 {
                break;
            }
            called!(PACKED_BINS);
            // SAFETY: complete disjoint bins, at least 16 bytes of readable
            // lookahead and at most 42*48 bytes initialized in a 2112-byte region.
            let written = unsafe {
                zm_packed_bins(
                    data.as_ptr(),
                    n * bin_bytes,
                    result.as_mut_ptr().cast(),
                    &args,
                    width.div_ceil(4),
                    stride,
                    #[cfg(target_arch = "aarch64")]
                    last,
                )
            };
            assert_eq!(written, n * size_of::<Bin>());
            for b in &result[..n] {
                // SAFETY: the checked length covers every lane of this bin.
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
        let mut state = Stats {
            indices: MASKS[c.width - 1][c.offset],
            base: [c.base; 2],
            min: [r.min; 2],
            max: [r.max; 2],
            sum: [r.sum, 0.],
        };
        let done = scan(c, range, |src, bytes, stride| {
            called!(PACKED_REDUCE);
            // SAFETY: same read bounds as classification, disjoint 96-byte state.
            unsafe { zm_packed_reduce(src, bytes, &mut state, stride) }
        });
        r.min = state.min[0].min(state.min[1]);
        r.max = state.max[0].max(state.max[1]);
        r.sum = state.sum[0] + state.sum[1];
        done
    }
}
