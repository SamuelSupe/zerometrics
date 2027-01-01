//! Bounded gather/scatter for plain samples.
#[cfg(zero_native)]
use super::{chunks, ffi};
use crate::{
    layout::{Last, Row},
    model::{Input, SampleRef, SeriesId},
};
use std::mem::MaybeUninit;

#[cfg(zero_native)]
c_abi! { struct HeadArgs { latest: Last, links: [u32; 4], advance: [u32; 4] } }

fn plain_before(l: &Last, ts: i64) -> bool {
    l.ts < ts && l.sub_ns == 0 && l.flags == 0
}
#[cfg(zero_native)]
fn max_u32_span(first: SeriesId, limit: usize) -> usize {
    (u64::from(u32::MAX) - u64::from(first) + 1).min(limit as u64) as usize
}
fn next_id(first: SeriesId, off: usize) -> Option<SeriesId> {
    u32::try_from(off).ok().and_then(|o| first.checked_add(o))
}

pub fn fresh(last: &[Last], ts: i64) -> bool {
    #[allow(unused_mut)]
    let mut ok = true;
    let done = native_chunks!(last.len(), 4, 4, 256, |i, n| {
        called!(FRESH);
        ok = unsafe { ffi::zm_fresh(last.as_ptr().add(i), n * 16, [ts; 2].as_ptr()) } == 0;
        ok
    });
    ok && last[done..].iter().all(|l| plain_before(l, ts))
}

#[cfg(zero_native)]
fn gather_chunks(
    words: &mut Vec<u64>,
    len: usize,
    max: usize,
    mut f: impl FnMut(*mut u64, usize, usize) -> bool,
) -> bool {
    let mut ok = true;
    chunks(len, 4, 4, max, |pos, n| {
        ok = f(unsafe { words.as_mut_ptr().add(pos) }, pos, n);
        if ok {
            unsafe { words.set_len(pos + n) };
        }
        ok
    });
    ok
}

/// Return the variation mask for the longest consecutive plain prefix (clamped to `u32::MAX`).
pub fn gather(input: &[Input], first: SeriesId, ts: i64, words: &mut Vec<u64>) -> u64 {
    words.clear();
    let Some(first_in) = input.first() else {
        return 0;
    };
    words.reserve(input.len());
    let (base, mut mask) = (first_in.bits, 0);
    #[cfg(zero_native)]
    gather_chunks(
        words,
        max_u32_span(first, input.len()),
        100,
        |dst, pos, n| {
            let mut st = [
                [first as u64 + pos as u64, ts as u64],
                [1, 0],
                [base; 2],
                [0; 2],
            ];
            called!(WAL_GATHER);
            let ok =
                unsafe { ffi::zm_wal_gather(dst, n * 8, input.as_ptr().add(pos), st.as_mut_ptr()) }
                    == 0;
            if ok {
                mask |= st[3][0] | st[3][1];
            }
            ok
        },
    );
    for p in &input[words.len()..] {
        if next_id(first, words.len()).is_none_or(|e| !p.plain_at(e, ts)) {
            break;
        }
        mask |= p.bits ^ base;
        words.push(p.bits);
    }
    mask
}

/// Gather the plain prefix for replicas checking freshness (clamped to `u32::MAX`).
pub fn replica_gather(
    input: &[Input],
    first: SeriesId,
    ts: i64,
    latest: &[Last],
    words: &mut Vec<u64>,
) -> bool {
    let limit = input.len().min(latest.len());
    words.clear();
    words.reserve(limit);
    #[cfg(zero_native)]
    gather_chunks(words, max_u32_span(first, limit), 100, |dst, pos, n| {
        let params = [
            [first as u64 + pos as u64, ts as u64],
            [1, 0],
            [ts as u64; 2],
        ];
        called!(REPLICA_GATHER);
        unsafe {
            ffi::zm_replica_gather(
                dst,
                n * 8,
                input.as_ptr().add(pos),
                params.as_ptr(),
                latest.as_ptr().add(pos),
            ) == 0
        }
    });
    let mut valid = true;
    for i in words.len()..limit {
        if next_id(first, i).is_none_or(|e| !input[i].plain_at(e, ts)) {
            break;
        }
        valid &= plain_before(&latest[i], ts);
        words.push(input[i].bits);
    }
    valid
}

pub fn append_rows(
    dst: &mut [MaybeUninit<Row>],
    links: &mut [u32],
    latest: &mut [Last],
    words: &[u64],
    recent: Last,
    start: u32,
) -> usize {
    #[cfg(zero_native)]
    if super::enabled() {
        const { assert!(size_of::<HeadArgs>() == 48) };
        let n = words.len() & !3;
        assert!(
            dst.len() >= n && links.len() >= n && latest.len() >= n && next_id(start, n).is_some(),
            "head_run bounds"
        );
        return chunks(n, 4, 4, 204, |pos, len| {
            let i = start + pos as u32;
            let args = HeadArgs {
                latest: recent,
                links: [i + 1, i + 2, i + 3, i + 4],
                advance: [4; 4],
            };
            called!(HEAD_RUN);
            unsafe {
                ffi::zm_head_run(
                    dst.as_mut_ptr().add(pos).cast(),
                    len * 4,
                    links.as_mut_ptr().add(pos),
                    words.as_ptr().add(pos),
                    (&raw const args).cast(),
                    latest.as_mut_ptr().add(pos),
                );
            }
            true
        });
    }
    let _ = (dst, links, latest, words, recent, start);
    0
}

pub fn regular(input: &[SampleRef<'_>], words: &mut Vec<u64>) -> Option<u64> {
    #[cfg(zero_native)]
    if super::enabled() && input.len() >= 16 {
        const {
            assert!(
                size_of::<SampleRef>() == 32
                    && std::mem::offset_of!(SampleRef, ts) == 0
                    && std::mem::offset_of!(SampleRef, bits) == 8
            );
        }
        let (first, step) = (input[0].ts, input[1].ts as i128 - input[0].ts as i128);
        if step <= 0 || first as i128 + step * (input.len() - 1) as i128 != input.last()?.ts as i128
        {
            return None;
        }
        words.clear();
        words.reserve(input.len());
        let (base, mut mask) = (input[0].bits, 0);
        if !gather_chunks(words, input.len(), 128, |dst, pos, n| {
            let t = (first as i128 + step * pos as i128) as u64;
            let mut st = [
                [t, t.wrapping_add(step as u64)],
                [(step * 2) as u64; 2],
                [base; 2],
                [0; 2],
            ];
            called!(COLUMN_GATHER);
            let ok = unsafe {
                ffi::zm_column_gather(dst, n * 8, input.as_ptr().add(pos).cast(), st.as_mut_ptr())
            } == 0;
            if ok {
                mask |= st[3][0] | st[3][1];
            }
            ok
        }) {
            return None;
        }
        for p in &input[words.len()..] {
            if first as i128 + step * words.len() as i128 != p.ts as i128 {
                return None;
            }
            mask |= p.bits ^ base;
            words.push(p.bits);
        }
        return Some(mask);
    }
    let _ = (input, words);
    None
}
