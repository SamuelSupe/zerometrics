#[cfg(zero_native)]
link_leaves!("minimum", "maximum", "sum_exact", "float_flags");

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_minimum(bits: *const u64, bytes: usize) -> u64;
    fn zm_maximum(bits: *const u64, bytes: usize) -> u64;
    fn zm_sum_exact(bits: *const u64, bytes: usize) -> u64;
    fn zm_float_flags(bits: *const u64, bytes: usize) -> u64;
}

#[derive(Debug, PartialEq)]
pub struct FloatFlags {
    pub ascending: bool,
    pub vector_extrema: bool,
}

/// Reject non-finite samples. Keep signed zero and subnormal extrema on the
/// ordered scalar path. Unsigned bit order implies float order only when
/// all sign bits are clear, which follows from a sorted run's final word.
pub fn float_flags(bits: &[u64]) -> Option<FloatFlags> {
    let mut ordered = true;
    let mut vector = true;
    let mut previous = 0;
    let mut inspect = |word: u64| {
        let magnitude = word & !(1u64 << 63);
        vector &= (word == 0) | (magnitude >= 1 << 52);
        magnitude < f64::INFINITY.to_bits()
    };
    #[cfg(not(zero_native))]
    let rest = bits;
    #[cfg(zero_native)]
    let mut rest = bits;
    #[cfg(zero_native)]
    if bits.len() >= 16 && super::enabled() {
        while rest.len() >= 8 {
            let n = rest.len().min(512) & !7;
            let group = &rest[..n];
            called!(FLOAT_FLAGS);
            // SAFETY: read-only groups of eight words, at most 4096 bytes.
            let flags = unsafe { zm_float_flags(group.as_ptr(), n * 8) };
            ordered &= previous <= group[0] && flags & 2 == 0;
            previous = group[n - 1];
            if flags & 1 != 0 && !group.iter().copied().all(&mut inspect) {
                return None;
            }
            rest = &rest[n..];
        }
    }
    for &word in rest {
        if !inspect(word) {
            return None;
        }
        ordered &= previous <= word;
        previous = word;
    }
    Some(FloatFlags {
        ascending: ordered && previous >> 63 == 0,
        vector_extrema: vector,
    })
}

/// Sum integer-valued binary64 samples when the sum of their absolute
/// values is at most 2^53. Only then is reassociation lossless.
#[inline]
pub fn sum_exact(bits: &[u64]) -> f64 {
    let mut sum = 0.;
    #[cfg(not(zero_native))]
    let rest = bits;
    #[cfg(zero_native)]
    let mut rest = bits;
    #[cfg(zero_native)]
    if bits.len() >= 8 && super::enabled() {
        while rest.len() >= 8 {
            let n = rest.len().min(512) & !7;
            // SAFETY: the leaf only reads the specified 64-byte groups.
            called!(SUM_EXACT);
            sum += f64::from_bits(unsafe { zm_sum_exact(rest.as_ptr(), n * 8) });
            rest = &rest[n..];
        }
    }
    for &word in rest {
        sum += f64::from_bits(word);
    }
    sum
}

/// Reduce a nonempty slice of finite binary64 words with no negative zero.
/// Those invariants are established when the query column is loaded.
#[inline]
pub fn extreme<const MAX: bool>(bits: &[u64]) -> f64 {
    assert!(!bits.is_empty(), "extreme requires a nonempty slice");
    let mut value = f64::from_bits(bits[0]);
    #[cfg(not(zero_native))]
    let rest = bits;
    #[cfg(zero_native)]
    let mut rest = bits;
    #[cfg(zero_native)]
    if bits.len() >= 8 && super::enabled() {
        while rest.len() >= 8 {
            let n = rest.len().min(512) & !7;
            // SAFETY: n is a positive multiple of eight and n*8 <= 4096.
            // Both read-only leaves cover exactly these complete groups.
            let word = unsafe {
                if MAX {
                    called!(MAXIMUM);
                    zm_maximum(rest.as_ptr(), n * 8)
                } else {
                    called!(MINIMUM);
                    zm_minimum(rest.as_ptr(), n * 8)
                }
            };
            let f = f64::from_bits(word);
            if if MAX { f > value } else { f < value } {
                value = f;
            }
            rest = &rest[n..];
        }
    }
    for &word in rest {
        let f = f64::from_bits(word);
        if if MAX { f > value } else { f < value } {
            value = f;
        }
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn classification_preserves_special_values_and_cross_chunk_resets() {
        let mut bits = vec![1f64.to_bits(); 1027];
        assert!(float_flags(&bits).unwrap().ascending);
        for at in [7, 15, 63, 511, 512, 1023, 1024, 1026] {
            for v in [0., -0., f64::from_bits(1), -1., f64::INFINITY, f64::NAN] {
                bits[at] = v.to_bits();
                let info = float_flags(&bits);
                if v.is_finite() {
                    let flags = info.unwrap();
                    assert!(!flags.ascending, "reset at {at}");
                    assert_eq!(flags.vector_extrema, v.to_bits() == 0 || v == -1.);
                } else {
                    assert!(info.is_none());
                }
            }
            bits[at] = 1f64.to_bits();
        }
    }
    #[test]
    fn extrema_cover_the_final_word_and_chunk_boundaries() {
        let mut bits: Vec<_> = (0..2160)
            .map(|i| ((i as f64).sin() * 1e120).to_bits())
            .collect();
        for n in [
            1, 7, 8, 9, 15, 16, 17, 31, 48, 57, 64, 150, 511, 512, 513, 1023, 1024, 1025, 2049,
        ] {
            for at in [0, n / 2, n - 1] {
                let saved = bits[at];
                bits[at] = f64::MAX.to_bits();
                assert_eq!(extreme::<true>(&bits[..n]), f64::MAX);
                bits[at] = f64::MIN.to_bits();
                assert_eq!(extreme::<false>(&bits[..n]), f64::MIN);
                bits[at] = saved;
            }
        }
    }
}
