//! Each slot represents an independent evaluation time. A series contributes
//! to each lane in the original PromQL visitation order.
#[cfg(zero_native)]
link_leaves!("accumulate", "events");

#[derive(Default, Clone, Copy)]
#[repr(C)]
pub struct Slot {
    pub value: f64,
    pub correction: f64,
}

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_accumulate(slots: *mut Slot, bytes: usize, row: *const f64);
    fn zm_events(words: *const u64, bytes: usize, masks: *mut u64, changes: u64);
}

// Neumaier update. Keep subtraction and both additions separate.
#[inline]
pub fn add(sum: &mut f64, c: &mut f64, v: f64) {
    let next = *sum + v;
    *c += if sum.abs() >= v.abs() {
        (*sum - next) + v
    } else {
        (v - next) + *sum
    };
    *sum = next;
}

pub fn accumulate(slots: &mut [Slot], row: &[f64]) {
    assert_eq!(slots.len(), row.len());
    let mut i = 0;
    #[cfg(zero_native)]
    if super::enabled() {
        const {
            assert!(size_of::<Slot>() == 16);
            assert!(std::mem::offset_of!(Slot, value) == 0);
            assert!(std::mem::offset_of!(Slot, correction) == 8);
        }
        while row.len() - i >= 2 {
            let n = (row.len() - i).min(256) & !1;
            called!(ACCUMULATE);
            // SAFETY: n independent pairs of doubles in the mutable slice,
            // at most 4096 bytes, and n input values in a disjoint slice.
            unsafe { zm_accumulate(slots.as_mut_ptr().add(i), n * 8, row.as_ptr().add(i)) };
            i += n;
        }
    }
    while i < row.len() {
        let s = &mut slots[i];
        add(&mut s.value, &mut s.correction, row[i]);
        i += 1;
    }
}

/// Append the left index of each adjacent reset or change. Equality is
/// floating point equality: the two signs of zero are the same value.
pub fn events(bits: &[u64], changes: bool, out: &mut Vec<usize>) {
    let mut i = 0;
    #[cfg(zero_native)]
    if super::enabled() && bits.len() >= 17 {
        let mut masks = [0u64; 32];
        let invert = if changes { u64::MAX } else { 0 };
        while bits.len() - i > 8 {
            let n = (bits.len() - i - 1).min(256) & !7;
            called!(EVENTS);
            // SAFETY: n adjacent comparisons read n+1 words and initialize
            // n bytes of masks. Successive slices share one read-only word.
            unsafe {
                zm_events(
                    bits.as_ptr().add(i),
                    n * 8,
                    masks.as_mut_ptr(),
                    changes as u64,
                )
            };
            for &m in &masks[..n / 8] {
                let mut found = (m ^ invert) & 0x0101_0101_0101_0101;
                while found != 0 {
                    out.push(i + (found.trailing_zeros() as usize >> 3));
                    found &= found - 1;
                }
                i += 8;
            }
        }
    }
    while i + 1 < bits.len() {
        let (a, b) = (f64::from_bits(bits[i]), f64::from_bits(bits[i + 1]));
        if if changes { a != b } else { a > b } {
            out.push(i);
        }
        i += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adjacent_events_preserve_resets_signed_zeros_and_boundaries() {
        let data = [
            1.,
            -1.,
            0.,
            -0.,
            f64::from_bits(1),
            7.,
            7.,
            2.,
            -4.,
            -4.,
            -3.,
        ];
        let bits: Vec<_> = data
            .iter()
            .cycle()
            .take(1039)
            .map(|v| v.to_bits())
            .collect();
        for n in [0, 1, 2, 8, 9, 16, 17, 18, 256, 257, 258, 513, 1039] {
            for changes in [false, true] {
                let mut got = vec![];
                events(&bits[..n], changes, &mut got);
                let want: Vec<_> = bits[..n]
                    .windows(2)
                    .enumerate()
                    .filter_map(|(i, w)| {
                        let (a, b) = (f64::from_bits(w[0]), f64::from_bits(w[1]));
                        (if changes { a != b } else { a > b }).then_some(i)
                    })
                    .collect();
                assert_eq!(got, want);
            }
        }
    }

    #[test]
    fn adjacent_steps_keep_distinct_neumaier_corrections() {
        let samples = [1e26, -0., 1., -1e26, 0., -1e-35, 2., 1e-200, 3.5, -5.];
        let mut slots = [Slot::default(); 517];
        let mut reference = slots;
        for t in 0..31 {
            let row = std::array::from_fn::<_, 517, _>(|i| samples[(i + t) % samples.len()]);
            accumulate(&mut slots, &row);
            for ((s, r), v) in slots.iter().zip(&mut reference).zip(row) {
                add(&mut r.value, &mut r.correction, v);
                assert_eq!(s.value.to_bits(), r.value.to_bits());
                assert_eq!(s.correction.to_bits(), r.correction.to_bits());
            }
        }
    }
}
