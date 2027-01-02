//! Ingest byte scanners: first-of-4 delimiter search and bounded ASCII decimal parsing.
#[cfg(zero_native)]
use super::ffi;

/// Maximum decimal digits consumed by [`parse_u64_digits`] (never overflows `u64`).
pub const MAX_U64_DIGITS: usize = 19;

/// Returns the index of the first byte equal to any of `d0..=d3`, or `bytes.len()` if none.
#[inline]
pub fn find_delim4(bytes: &[u8], d0: u8, d1: u8, d2: u8, d3: u8) -> usize {
    #[allow(unused_mut)]
    let mut pos = 0;
    #[cfg(zero_native)]
    if bytes.len() >= 16 && super::enabled() {
        let packed = u64::from(u32::from_le_bytes([d0, d1, d2, d3]));
        while bytes.len() - pos >= 16 {
            let chunk = (bytes.len() - pos).min(4096);
            let done = chunk & !15;
            called!(FIND_DELIM4);
            let hit = unsafe { ffi::zm_find_delim4(bytes.as_ptr().add(pos), chunk, packed) };
            if hit < done {
                return pos + hit;
            }
            pos += done;
        }
    }
    bytes[pos..]
        .iter()
        .position(|&b| b == d0 || b == d1 || b == d2 || b == d3)
        .map_or(bytes.len(), |k| pos + k)
}

/// Parses up to 19 leading ASCII decimal digits; returns `(value, digits_consumed)`.
#[inline]
pub fn parse_u64_digits(bytes: &[u8]) -> (u64, usize) {
    #[cfg(zero_native)]
    if bytes.len() >= 8 && super::enabled() {
        let mut val = 0u64;
        called!(PARSE_U64_DIGITS);
        let n =
            unsafe { ffi::zm_parse_u64_digits(bytes.as_ptr(), bytes.len().min(4096), &mut val) };
        return (val, n.min(MAX_U64_DIGITS));
    }
    parse_u64_digits_scalar(bytes)
}

#[inline]
fn parse_u64_digits_scalar(bytes: &[u8]) -> (u64, usize) {
    let mut acc = 0u64;
    for (i, &b) in bytes.iter().take(MAX_U64_DIGITS).enumerate() {
        let d = b.wrapping_sub(b'0');
        if d > 9 {
            return (acc, i);
        }
        acc = acc * 10 + u64::from(d);
    }
    (acc, bytes.len().min(MAX_U64_DIGITS))
}
