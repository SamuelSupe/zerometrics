//! Query preparation for plain, uncompressed time/value pairs.
#[cfg(zero_native)]
link_leaves!("query_gather", "integer_check");

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_query_gather(
        values: *mut u64,
        bytes: usize,
        pairs: *const [u64; 2],
        params: *const [u64; 2],
    ) -> u64;
    fn zm_integer_check(values: *const u64, bytes: usize, limit: *const u64) -> u64;
}

/// Return the grid stride (zero for irregular times) and the original value
/// words. A duplicate, an inversion or an unrepresentable time span needs
/// the upstream iterator. The caller still checks float classes separately.
pub fn gather(pairs: &[[u64; 2]]) -> Option<(i64, Vec<u64>)> {
    let &[first, bits] = pairs.first()?;
    let first = first as i64;
    (pairs.last()?[0] as i64).checked_sub(first)?;
    let mut stride = match pairs.get(1) {
        Some(p) => (p[0] as i64).checked_sub(first)?,
        None => 1,
    };
    if stride <= 0 {
        return None;
    }

    let mut values = Vec::with_capacity(pairs.len());
    values.push(bits);
    #[cfg(zero_native)]
    if pairs.len() >= 17 && super::enabled() {
        while pairs.len() - values.len() >= 4 {
            let pos = values.len();
            let n = (pairs.len() - pos).min(256) & !3;
            let params = [[pairs[pos - 1][0]; 2], [stride as u64; 2]];
            called!(QUERY_GATHER);
            // SAFETY: complete groups of four, up to 4096 input bytes,
            // with disjoint output reserved for all n words. Each chunk
            // compares its first timestamp with the preceding chunk's last.
            let flags = unsafe {
                zm_query_gather(
                    values.as_mut_ptr().add(pos),
                    n * 8,
                    pairs.as_ptr().add(pos),
                    params.as_ptr(),
                )
            };
            if flags & 2 != 0 {
                return None;
            }
            if flags & 1 != 0 {
                stride = 0;
            }
            // SAFETY: all n output words were initialized by the leaf.
            unsafe { values.set_len(pos + n) };
        }
    }
    let mut previous = pairs[values.len() - 1][0] as i64;
    for &[time, bits] in &pairs[values.len()..] {
        let time = time as i64;
        if time <= previous {
            return None;
        }
        if time.checked_sub(previous)? != stride {
            stride = 0;
        }
        previous = time;
        values.push(bits);
    }
    Some((stride, values))
}

/// Only admit a different summation order if every possible intermediate
/// integer sum is representable. The input is the entire nonempty column,
/// already classified as finite and free of negative zero and subnormals.
pub fn exact_integers(bits: &[u64]) -> bool {
    if bits.is_empty() {
        return true;
    }
    let bound = ((1u64 << 53) / bits.len() as u64) as f64;
    let exact = |&word: &u64| {
        if word == (-0.0f64).to_bits() {
            return false;
        }
        let f = f64::from_bits(word);
        f.abs() <= bound && f.trunc() == f
    };
    #[cfg(zero_native)]
    let bits = if bits.len() >= 16 && super::enabled() {
        if !exact(&bits[0]) {
            return false;
        }
        let limit = [bound.to_bits() << 1; 2];
        let mut rest = bits;
        while rest.len() >= 8 {
            let n = rest.len().min(512) & !7;
            called!(INTEGER_CHECK);
            // SAFETY: read-only groups of eight words, at most 4096 bytes.
            // Both lanes compare to the original whole-column bound.
            if unsafe { zm_integer_check(rest.as_ptr(), n * 8, limit.as_ptr()) } != 0 {
                return false;
            }
            rest = &rest[n..];
        }
        rest
    } else {
        bits
    };
    bits.iter().all(exact)
}
