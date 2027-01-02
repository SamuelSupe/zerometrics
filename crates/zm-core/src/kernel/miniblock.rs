//! MIN2 miniblock little-endian byte-plane transposition for `u32` / `u64` columns.
//!
//! Plane layout: `planes[b * stride + i]` holds byte `b` (little-endian) of element `i`.
#[cfg(zero_native)]
use super::{chunks, ffi};

/// `zm_{un,}transpose_u64` contract bounds: `stride <= 1 MiB`, `count <= 64`, 512-byte element span.
#[cfg(zero_native)]
const U64_MAX_STRIDE: usize = 1 << 20;
#[cfg(zero_native)]
const U64_CHUNK: usize = 64;

#[inline]
fn plane_end(stride: usize, planes: usize, start: usize, len: usize) -> Option<usize> {
    stride
        .checked_mul(planes - 1)?
        .checked_add(start)?
        .checked_add(len)
}

/// Appends 4 contiguous byte planes of length `src.len()` to `out`.
pub fn transpose_u32(src: &[u32], out: &mut Vec<u8>) {
    let n = src.len();
    let base = out.len();
    let total = n
        .checked_mul(4)
        .and_then(|t| t.checked_add(base))
        .expect("transpose_u32 size overflow");
    out.resize(total, 0);
    let (p0, rest) = out[base..].split_at_mut(n);
    let (p1, rest) = rest.split_at_mut(n);
    let (p2, p3) = rest.split_at_mut(n);
    let done = native_chunks!(n, 8, 8, 4096, |i, c| {
        called!(TRANSPOSE_U32);
        let r = unsafe {
            ffi::zm_transpose_u32(
                src.as_ptr().add(i),
                c,
                p0.as_mut_ptr().add(i),
                p1.as_mut_ptr().add(i),
                p2.as_mut_ptr().add(i),
                p3.as_mut_ptr().add(i),
            )
        };
        r == c
    });
    for (i, &v) in src.iter().enumerate().skip(done) {
        let b = v.to_le_bytes();
        (p0[i], p1[i], p2[i], p3[i]) = (b[0], b[1], b[2], b[3]);
    }
}

/// Gathers `dst.len()` `u32`s starting at element `start` from 4 byte planes spaced `stride` apart.
///
/// # Panics
/// If `planes` is shorter than `3 * stride + start + dst.len()` (callers validate page layout first).
pub fn untranspose_u32(planes: &[u8], stride: usize, start: usize, dst: &mut [u32]) {
    let n = dst.len();
    if n == 0 {
        return;
    }
    assert!(
        plane_end(stride, 4, start, n).is_some_and(|e| e <= planes.len()),
        "untranspose_u32 planes out of bounds"
    );
    let p = |k: usize| &planes[k * stride + start..][..n];
    let (p0, p1, p2, p3) = (p(0), p(1), p(2), p(3));
    let done = native_chunks!(n, 8, 8, 4096, |i, c| {
        called!(UNTRANSPOSE_U32);
        let r = unsafe {
            ffi::zm_untranspose_u32(
                dst.as_mut_ptr().add(i),
                c,
                p0.as_ptr().add(i),
                p1.as_ptr().add(i),
                p2.as_ptr().add(i),
                p3.as_ptr().add(i),
            )
        };
        r == c
    });
    for (i, d) in dst.iter_mut().enumerate().skip(done) {
        *d = u32::from_le_bytes([p0[i], p1[i], p2[i], p3[i]]);
    }
}

/// Appends 8 contiguous byte planes of length `src.len()` to `out`.
pub fn transpose_u64(src: &[u64], out: &mut Vec<u8>) {
    let n = src.len();
    let base = out.len();
    let total = n
        .checked_mul(8)
        .and_then(|t| t.checked_add(base))
        .expect("transpose_u64 size overflow");
    out.resize(total, 0);
    let planes = &mut out[base..];
    #[allow(unused_mut)]
    let mut done = 0;
    #[cfg(zero_native)]
    if n <= U64_MAX_STRIDE {
        // The leaf declares a fixed 512-byte `src` span: stage short chunks in a full buffer.
        let mut buf = [0u64; U64_CHUNK];
        done = chunks(n, 8, 8, U64_CHUNK, |i, c| {
            let s = if c == U64_CHUNK {
                src[i..i + U64_CHUNK].as_ptr()
            } else {
                buf[..c].copy_from_slice(&src[i..i + c]);
                buf.as_ptr()
            };
            let dst = &mut planes[i..];
            let dst_bytes = 7 * n + c;
            debug_assert!(dst_bytes <= dst.len());
            called!(TRANSPOSE_U64);
            unsafe { ffi::zm_transpose_u64(s, dst_bytes, dst.as_mut_ptr(), n, c) == c }
        });
    }
    for (i, &v) in src.iter().enumerate().skip(done) {
        for (b, byte) in v.to_le_bytes().into_iter().enumerate() {
            planes[b * n + i] = byte;
        }
    }
}

/// Gathers `dst.len()` `u64`s starting at element `start` from 8 byte planes spaced `stride` apart.
///
/// # Panics
/// If `planes` is shorter than `7 * stride + start + dst.len()` (callers validate page layout first).
pub fn untranspose_u64(planes: &[u8], stride: usize, start: usize, dst: &mut [u64]) {
    let n = dst.len();
    if n == 0 {
        return;
    }
    assert!(
        plane_end(stride, 8, start, n).is_some_and(|e| e <= planes.len()),
        "untranspose_u64 planes out of bounds"
    );
    #[allow(unused_mut)]
    let mut done = 0;
    #[cfg(zero_native)]
    if stride <= U64_MAX_STRIDE {
        // The leaf declares a fixed 512-byte `dst` span: stage short chunks in a full buffer.
        let mut buf = [0u64; U64_CHUNK];
        done = chunks(n, 8, 8, U64_CHUNK, |i, c| {
            let src = &planes[start + i..];
            let src_bytes = 7 * stride + c;
            debug_assert!(src_bytes <= src.len());
            called!(UNTRANSPOSE_U64);
            if c == U64_CHUNK {
                let d = &mut dst[i..i + U64_CHUNK];
                unsafe {
                    ffi::zm_untranspose_u64(d.as_mut_ptr(), src_bytes, src.as_ptr(), stride, c) == c
                }
            } else {
                let r = unsafe {
                    ffi::zm_untranspose_u64(buf.as_mut_ptr(), src_bytes, src.as_ptr(), stride, c)
                };
                dst[i..i + c].copy_from_slice(&buf[..c]);
                r == c
            }
        });
    }
    for (j, d) in dst.iter_mut().enumerate().skip(done) {
        let k = start + j;
        *d = u64::from_le_bytes(std::array::from_fn(|b| planes[b * stride + k]));
    }
}
