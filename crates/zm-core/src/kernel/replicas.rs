//! Ordered plain replica columns. A failed pass leaves the original columns
//! untouched, so a later collision still has every vote.
type Pair = [u64; 2];

#[cfg(zero_native)]
link_leaves!("zip_times", "vote", "intervals");

#[cfg(zero_native)]
unsafe extern "C" {
    fn zm_intervals(intervals: *const Pair, bytes: usize, state: *mut Pair);
    fn zm_zip_times(a: *const Pair, bytes: usize, b: *const Pair, dst: *mut Pair) -> u64;
    fn zm_vote(a: *const Pair, bytes: usize, b: *const Pair, c: *const Pair, dst: *mut Pair)
    -> u64;
}

fn vote(a: &[Pair], b: &[Pair], c: &[Pair]) -> Option<Vec<Pair>> {
    if a.len() != b.len() || b.len() != c.len() {
        return None;
    }
    let mut result = Vec::<Pair>::with_capacity(a.len());
    #[cfg(zero_native)]
    if super::enabled() {
        for i in (0..a.len()).step_by(256) {
            let n = (a.len() - i).min(256);
            called!(VOTE);
            // SAFETY: same-length inputs. One 16-byte record per column
            // per iteration, output disjoint and 16*n <= 4096. The leaf
            // initializes the entire chunk iff it returns zero.
            unsafe {
                if zm_vote(
                    a.as_ptr().add(i),
                    n * 16,
                    b.as_ptr().add(i),
                    c.as_ptr().add(i),
                    result.as_mut_ptr().add(i),
                ) != 0
                {
                    return None;
                }
                result.set_len(i + n);
            }
        }
        return Some(result);
    }
    for ((x, y), z) in a.iter().zip(b).zip(c) {
        if x[0] != y[0] || y[0] != z[0] {
            return None;
        }
        result.push(if x == y || x == z {
            *x
        } else if y == z {
            *y
        } else {
            return None;
        });
    }
    Some(result)
}

fn ordered(mut a: &[Pair], mut b: &[Pair]) -> Option<Vec<Pair>> {
    let mut result = Vec::<Pair>::with_capacity(a.len() + b.len());
    #[cfg(zero_native)]
    if super::enabled() {
        while a.len().min(b.len()) >= 8 {
            let n = a.len().min(b.len()).min(256);
            let off = result.len();
            called!(ZIP_TIMES);
            // SAFETY: there are n readable pairs on each side, the leaf
            // advances each side at most once per output, and only full
            // success exposes the n initialized non-overlapping outputs.
            unsafe {
                if zm_zip_times(a.as_ptr(), n * 16, b.as_ptr(), result.as_mut_ptr().add(off)) != 0 {
                    return None;
                }
                result.set_len(off + n);
            }
            let through = result[off + n - 1][0] as i64;
            a = &a[a[..n].partition_point(|r| r[0] as i64 <= through)..];
            b = &b[b[..n].partition_point(|r| r[0] as i64 <= through)..];
        }
    }
    while let (Some(&x), Some(&y)) = (a.first(), b.first()) {
        if x[0] == y[0] && x[1] != y[1] {
            return None;
        }
        if x[0] as i64 <= y[0] as i64 {
            result.push(x);
            a = &a[1..];
            if x[0] == y[0] {
                b = &b[1..];
            }
        } else {
            result.push(y);
            b = &b[1..];
        }
    }
    result.extend_from_slice(a);
    result.extend_from_slice(b);
    Some(result)
}

pub fn merge(columns: &[Vec<Pair>]) -> Option<Vec<Pair>> {
    if columns
        .iter()
        .any(|c| c.windows(2).any(|p| p[0][0] as i64 >= p[1][0] as i64))
    {
        return None;
    }
    match columns {
        [a, b] => ordered(a, b),
        [a, b, c] => vote(a, b, c).or_else(|| ordered(&ordered(a, b)?, c)),
        _ => None,
    }
}

/// Intervals have already been deduplicated in order of end time.
/// Keep the first finish and reject later events that overlap it. Use a
/// 64-bit selection mask per block so no heap-owned sample has to cross ABI.
pub fn intervals(rows: &mut Vec<crate::model::Point>) {
    #[cfg(zero_native)]
    if rows.len() >= 32 && super::enabled() && select_intervals(rows).is_some() {
        return;
    }
    let mut end = i128::MIN;
    rows.retain(|p| {
        let sample = p.as_ref();
        if (sample.start_ns() as i128) < end {
            return false;
        }
        end = sample.end_ns();
        true
    });
}

#[cfg(zero_native)]
fn select_intervals(rows: &mut Vec<crate::model::Point>) -> Option<()> {
    let mut masks = smallvec::SmallVec::<[u64; 16]>::new();
    let mut pairs = [[0; 2]; 64];
    let mut state = [0; 2];
    let mut unchanged = true;
    for group in rows.chunks(64) {
        for (p, dst) in group.iter().zip(&mut pairs) {
            let s = p.as_ref();
            *dst = [s.start_ns(), u64::try_from(s.end_ns()).ok()?];
        }
        called!(INTERVALS);
        // SAFETY: two disjoint arrays. The leaf reads exactly n pairs
        // (n <= 64) and updates the previous end and one selection mask.
        unsafe { zm_intervals(pairs.as_ptr(), group.len() * 16, &mut state) }
        unchanged &= state[1].count_ones() as usize == group.len();
        masks.push(state[1]);
    }
    if !unchanged {
        let mut i = 0;
        rows.retain(|_| {
            let selected = masks[i / 64] & (1 << (i % 64)) != 0;
            i += 1;
            selected
        });
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ordered_gaps_and_majorities_preserve_integer_bits_across_chunks() {
        for n in [1, 7, 8, 9, 255, 256, 257, 512, 1025, 4097] {
            let orig: Vec<_> = (0..n)
                .map(|i| {
                    [
                        (i as i64 - 200) as u64,
                        [0, 1 << 63, super::super::STALE_BITS, 0x7ff8_0000_0000_0055][i % 4],
                    ]
                })
                .collect();
            let part = |offset: usize| {
                orig.iter()
                    .enumerate()
                    .filter(|(i, _)| *i % 3 != offset)
                    .map(|(_, v)| *v)
                    .collect::<Vec<_>>()
            };
            assert_eq!(merge(&[part(0), part(1), part(2)]).unwrap(), orig);
            assert_eq!(merge(&[part(1), part(2)]).unwrap(), orig);
            let mut replicas = [orig.clone(), orig.clone(), orig.clone()];
            for i in 0..n {
                replicas[i % 3][i][1] ^= 0x8001;
            }
            assert_eq!(merge(&replicas).unwrap(), orig);
            for (r, copy) in replicas.iter_mut().enumerate() {
                copy[n - 1][1] = r as u64;
            }
            assert!(merge(&replicas).is_none());
            assert!(merge(&replicas[..2]).is_none());
        }
    }
    #[test]
    fn delta_intervals_chain_across_mask_boundaries() {
        use crate::model::{DELTA, Point};
        for n in [1, 31, 32, 63, 64, 65, 129, 1025] {
            let mut data = vec![];
            let mut want = vec![];
            let mut previous = 0;
            for i in 0..n {
                let end = 10_000_000_000u64 + i * 4_000_000;
                let start = end
                    - if i % 3 == 0 || i == 64 {
                        6_000_000
                    } else {
                        4_000_000
                    };
                let mut detail = vec![DELTA];
                detail.extend_from_slice(&start.to_le_bytes());
                detail.extend_from_slice(&[0; 4]);
                let p = Point {
                    ts: (end / 1_000_000) as i64,
                    bits: i,
                    detail: detail.into(),
                };
                if start >= previous {
                    want.push(p.clone());
                    previous = end;
                }
                data.push(p);
            }
            intervals(&mut data);
            assert_eq!(data, want);
        }
    }
    #[test]
    fn signed_limits_and_repeated_timestamps() {
        let all = vec![[i64::MIN as u64, 1], [0, 2], [i64::MAX as u64, 4]];
        assert_eq!(merge(&[all[1..].to_vec(), all[..2].to_vec()]).unwrap(), all);
        assert!(merge(&[vec![[1, 2], [1, 3]], vec![[3, 4]]]).is_none());
        assert!(merge(&[vec![[1, 2], [0, 3]], vec![[3, 4]]]).is_none());
    }
}
