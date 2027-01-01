//! Query preparation for plain, uncompressed time/value pairs.
#[cfg(zero_native)]
use super::{chunks, ffi};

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
    {
        let mut ok = true;
        chunks(pairs.len() - 1, 16, 4, 256, |off, n| {
            let (pos, params) = (off + 1, [[pairs[off][0]; 2], [stride as u64; 2]]);
            called!(QUERY_GATHER);
            let fl = unsafe {
                ffi::zm_query_gather(
                    values.as_mut_ptr().add(pos),
                    n * 8,
                    pairs.as_ptr().add(pos),
                    params.as_ptr(),
                )
            };
            if fl & 2 != 0 {
                ok = false;
                return false;
            }
            if fl & 1 != 0 {
                stride = 0;
            }
            unsafe {
                values.set_len(pos + n);
            }
            true
        });
        if !ok {
            return None;
        }
    }
    let mut prev = pairs[values.len() - 1][0] as i64;
    for &[t, b] in &pairs[values.len()..] {
        let t = t as i64;
        if t <= prev {
            return None;
        }
        if t.checked_sub(prev)? != stride {
            stride = 0;
        }
        prev = t;
        values.push(b);
    }
    Some((stride, values))
}

pub fn exact_integers(bits: &[u64]) -> bool {
    if bits.is_empty() {
        return true;
    }
    let bound = ((1u64 << 53) / bits.len() as u64) as f64;
    let exact = |&w: &u64| {
        let f = f64::from_bits(w);
        w != (-0.0f64).to_bits() && f.abs() <= bound && f.trunc() == f
    };
    #[allow(unused_mut)]
    let mut ok = true;
    #[cfg(zero_native)]
    let done = if bits.len() >= 16 && super::enabled() {
        if !exact(&bits[0]) {
            return false;
        }
        let limit = [bound.to_bits() << 1; 2];
        chunks(bits.len(), 16, 8, 512, |i, n| {
            called!(INTEGER_CHECK);
            ok = unsafe { ffi::zm_integer_check(bits.as_ptr().add(i), n * 8, limit.as_ptr()) } == 0;
            ok
        })
    } else {
        0
    };
    #[cfg(not(zero_native))]
    let done = 0;
    ok && bits[done..].iter().all(exact)
}
