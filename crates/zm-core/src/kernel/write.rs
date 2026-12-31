//! Bounded gather/scatter for plain samples. The writer owns all dictionary,
//! visibility, persistence and duplicate decisions.
use crate::{
    layout::{Last, Row},
    model::{Input, SampleRef, SeriesId},
};
use std::mem::MaybeUninit;

#[cfg(zero_native)]
link_leaves!(
    "head_run",
    "replica_gather",
    "fresh",
    "wal_gather",
    "column_gather"
);

#[cfg(zero_native)]
#[repr(C)]
struct HeadArgs {
    latest: Last,
    links: [u32; 4],
    advance: [u32; 4],
}

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_fresh(last: *const Last, bytes: usize, ts: *const i64) -> u64;
    fn zm_wal_gather(dst: *mut u64, bytes: usize, src: *const Input, state: *mut [u64; 2]) -> u64;
    fn zm_replica_gather(
        dst: *mut u64,
        bytes: usize,
        src: *const Input,
        params: *const [u64; 2],
        latest: *const Last,
    ) -> u64;
    fn zm_head_run(
        dst: *mut Row,
        bytes: usize,
        links: *mut u32,
        src: *const u64,
        args: *const HeadArgs,
        latest: *mut Last,
    );
    fn zm_column_gather(dst: *mut u64, bytes: usize, src: *const u8, state: *mut [u64; 2]) -> u64;
}

fn plain_before(last: &Last, ts: i64) -> bool {
    last.ts < ts && last.sub_ns == 0 && last.flags == 0
}

/// Exclude the entire run on equal timestamps, earlier samples, or any
/// stored metadata. The writer rechecks such points with its ordinary rules.
pub fn fresh(last: &[Last], ts: i64) -> bool {
    #[cfg(zero_native)]
    let last = if super::enabled() {
        let mut tail = last;
        while tail.len() >= 4 {
            let n = tail.len().min(256) & !3;
            called!(FRESH);
            // SAFETY: n*16 <= 4096, four initialized Last entries per group.
            if unsafe { zm_fresh(tail.as_ptr(), n * 16, [ts; 2].as_ptr()) } != 0 {
                return false;
            }
            tail = &tail[n..];
        }
        tail
    } else {
        last
    };
    last.iter().all(|l| plain_before(l, ts))
}

/// Return the variation mask for the longest consecutive plain prefix.
/// A failed SIMD group remains outside the Vec length and is retried once.
pub fn gather(input: &[Input], first: SeriesId, ts: i64, words: &mut Vec<u64>) -> u64 {
    words.clear();
    let Some(first_input) = input.first() else {
        return 0;
    };
    words.reserve(input.len());
    let base = first_input.bits;
    let mut mask = 0;
    #[cfg(zero_native)]
    if super::enabled() {
        while input.len() - words.len() >= 4 {
            let pos = words.len();
            let n = (input.len() - pos).min(100) & !3;
            let mut state = [
                [first as u64 + pos as u64, ts as u64],
                [1, 0],
                [base; 2],
                [0; 2],
            ];
            called!(WAL_GATHER);
            // SAFETY: n*40 <= 4000, the layout is asserted in model.rs. Each
            // complete group stores four words inside the reserved allocation.
            unsafe {
                if zm_wal_gather(
                    words.as_mut_ptr().add(pos),
                    n * 8,
                    input.as_ptr().add(pos),
                    state.as_mut_ptr(),
                ) != 0
                {
                    break;
                }
                words.set_len(pos + n);
            }
            mask |= state[3][0] | state[3][1];
        }
    }
    for p in &input[words.len()..] {
        let Some(expected) = u32::try_from(words.len())
            .ok()
            .and_then(|off| first.checked_add(off))
        else {
            break;
        };
        if !p.plain_at(expected, ts) {
            break;
        }
        mask |= p.bits ^ base;
        words.push(p.bits);
    }
    mask
}

/// Gather the same plain prefix as the WAL encoder, checking freshness in
/// the same pass. Replicas already have a durable log and need no XOR mask.
/// Keep the complete prefix length even on a stale row so that the writer
/// only retries it once, under the ordinary per-point rules.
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
    if super::enabled() {
        while limit - words.len() >= 4 {
            let pos = words.len();
            let n = (limit - pos).min(100) & !3;
            let params = [
                [first as u64 + pos as u64, ts as u64],
                [1, 0],
                [ts as u64; 2],
            ];
            called!(REPLICA_GATHER);
            // SAFETY: n complete records fit both inputs (<=4000 and <=1600
            // bytes). Only the disjoint scratch allocation is written. The
            // failing chunk stays outside the Vec length until scalar retry.
            unsafe {
                if zm_replica_gather(
                    words.as_mut_ptr().add(pos),
                    n * 8,
                    input.as_ptr().add(pos),
                    params.as_ptr(),
                    latest.as_ptr().add(pos),
                ) != 0
                {
                    break;
                }
                words.set_len(pos + n);
            }
        }
    }
    let mut valid = true;
    for i in words.len()..limit {
        let Some(expected) = u32::try_from(i).ok().and_then(|off| first.checked_add(off)) else {
            break;
        };
        if !input[i].plain_at(expected, ts) {
            break;
        }
        valid &= plain_before(&latest[i], ts);
        words.push(input[i].bits);
    }
    valid
}

/// Return the number of initialized rows. The caller handles page tails.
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
        assert!(dst.len() >= n && links.len() >= n && latest.len() >= n);
        assert!(
            u32::try_from(n)
                .ok()
                .and_then(|len| start.checked_add(len))
                .is_some(),
            "head_run row index overflow"
        );
        let mut pos = 0;
        while pos < n {
            let len = (n - pos).min(204);
            let idx = start + pos as u32;
            let args = HeadArgs {
                latest: recent,
                links: [idx + 1, idx + 2, idx + 3, idx + 4],
                advance: [4; 4],
            };
            called!(HEAD_RUN);
            // SAFETY: all five regions are disjoint. len is divisible by four,
            // 20*len <= 4080 and 16*len <= 3264. Each row retains its old link.
            unsafe {
                zm_head_run(
                    dst.as_mut_ptr().add(pos).cast(),
                    len * 4,
                    links.as_mut_ptr().add(pos),
                    words.as_ptr().add(pos),
                    &args,
                    latest.as_mut_ptr().add(pos),
                );
            }
            pos += len;
        }
        return n;
    }
    let _ = (dst, links, latest, words, recent, start);
    0
}

/// Precondition for the fast encoder: the caller checked that all details
/// are empty. Exact endpoints rule out modular wrap within a regular grid.
pub fn regular(input: &[SampleRef<'_>], words: &mut Vec<u64>) -> Option<u64> {
    #[cfg(zero_native)]
    if super::enabled() && input.len() >= 16 {
        const _: () = {
            use std::mem::offset_of;
            assert!(size_of::<SampleRef>() == 32 && offset_of!(SampleRef, ts) == 0);
            assert!(offset_of!(SampleRef, bits) == 8);
        };
        let first = input[0].ts;
        let step = input[1].ts as i128 - first as i128;
        if step <= 0 || first as i128 + step * (input.len() - 1) as i128 != input.last()?.ts as i128
        {
            return None;
        }
        words.clear();
        words.reserve(input.len());
        let mut mask = 0;
        let base = input[0].bits;
        while input.len() - words.len() >= 4 {
            let pos = words.len();
            let n = (input.len() - pos).min(128) & !3;
            let t = (first as i128 + step * pos as i128) as u64;
            let mut state = [
                [t, t.wrapping_add(step as u64)],
                [(step * 2) as u64; 2],
                [base; 2],
                [0; 2],
            ];
            called!(COLUMN_GATHER);
            // SAFETY: n*32 <= 4096. Each iteration reads only the first
            // 16 bytes of four SampleRefs and initializes four output words.
            unsafe {
                if zm_column_gather(
                    words.as_mut_ptr().add(pos),
                    n * 8,
                    input.as_ptr().add(pos).cast(),
                    state.as_mut_ptr(),
                ) != 0
                {
                    return None;
                }
                words.set_len(pos + n);
            }
            mask |= state[3][0] | state[3][1];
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
