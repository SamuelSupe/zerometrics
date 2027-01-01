#[cfg(zero_native)]
use super::ffi;

#[derive(Debug, PartialEq)]
pub struct FloatFlags {
    pub ascending: bool,
    pub vector_extrema: bool,
}

pub fn float_flags(bits: &[u64]) -> Option<FloatFlags> {
    #[allow(unused_mut)]
    let (mut ordered, mut vector, mut prev, mut ok) = (true, true, 0u64, true);
    let mut inspect = |w: u64| {
        let mag = w & !(1u64 << 63);
        vector &= (w == 0) | (mag >= 1 << 52);
        mag < f64::INFINITY.to_bits()
    };
    let done = native_chunks!(bits.len(), 16, 8, 512, |i, n| {
        let g = &bits[i..i + n];
        called!(FLOAT_FLAGS);
        let fl = unsafe { ffi::zm_float_flags(g.as_ptr(), n * 8) };
        ordered &= prev <= g[0] && fl & 2 == 0;
        prev = g[n - 1];
        ok = fl & 1 == 0 || g.iter().copied().all(&mut inspect);
        ok
    });
    if !ok {
        return None;
    }
    for &w in &bits[done..] {
        if !inspect(w) {
            return None;
        }
        (ordered, prev) = (ordered && prev <= w, w);
    }
    Some(FloatFlags {
        ascending: ordered && prev >> 63 == 0,
        vector_extrema: vector,
    })
}

#[inline]
pub fn sum_exact(bits: &[u64]) -> f64 {
    #[allow(unused_mut)]
    let mut sum = 0.;
    let done = native_chunks!(bits.len(), 8, 8, 512, |i, n| {
        called!(SUM_EXACT);
        sum += f64::from_bits(unsafe { ffi::zm_sum_exact(bits.as_ptr().add(i), n * 8) });
        true
    });
    bits[done..].iter().fold(sum, |s, &w| s + f64::from_bits(w))
}

#[inline]
pub fn extreme<const MAX: bool>(bits: &[u64]) -> f64 {
    assert!(!bits.is_empty(), "extreme requires a nonempty slice");
    let mut val = f64::from_bits(bits[0]);
    let mut fold = |f: f64| {
        if (MAX && f > val) || (!MAX && f < val) {
            val = f;
        }
    };
    let done = native_chunks!(bits.len(), 8, 8, 512, |i, n| {
        let w = unsafe {
            if MAX {
                called!(MAXIMUM);
                ffi::zm_maximum(bits.as_ptr().add(i), n * 8)
            } else {
                called!(MINIMUM);
                ffi::zm_minimum(bits.as_ptr().add(i), n * 8)
            }
        };
        fold(f64::from_bits(w));
        true
    });
    bits[done..].iter().for_each(|&w| fold(f64::from_bits(w)));
    val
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
