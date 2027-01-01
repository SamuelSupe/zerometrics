//! Ordered plain replica columns and Delta interval deduplication.
#[cfg(zero_native)]
use super::ffi;
type Pair = [u64; 2];

fn vote(a: &[Pair], b: &[Pair], c: &[Pair]) -> Option<Vec<Pair>> {
    if a.len() != b.len() || b.len() != c.len() {
        return None;
    }
    let mut out = Vec::<Pair>::with_capacity(a.len());
    #[cfg(zero_native)]
    if super::enabled() {
        for i in (0..a.len()).step_by(256) {
            let n = (a.len() - i).min(256);
            called!(VOTE);
            unsafe {
                if ffi::zm_vote(
                    a.as_ptr().add(i),
                    n * 16,
                    b.as_ptr().add(i),
                    c.as_ptr().add(i),
                    out.as_mut_ptr().add(i),
                ) != 0
                {
                    return None;
                }
                out.set_len(i + n);
            }
        }
        return Some(out);
    }
    for ((x, y), z) in a.iter().zip(b).zip(c) {
        if x[0] != y[0] || y[0] != z[0] {
            return None;
        }
        out.push(if x == y || x == z {
            *x
        } else if y == z {
            *y
        } else {
            return None;
        });
    }
    Some(out)
}

fn ordered(mut a: &[Pair], mut b: &[Pair]) -> Option<Vec<Pair>> {
    let mut out = Vec::<Pair>::with_capacity(a.len() + b.len());
    #[cfg(zero_native)]
    if super::enabled() {
        while a.len().min(b.len()) >= 8 {
            let (n, off) = (a.len().min(b.len()).min(256), out.len());
            called!(ZIP_TIMES);
            unsafe {
                if ffi::zm_zip_times(a.as_ptr(), n * 16, b.as_ptr(), out.as_mut_ptr().add(off)) != 0
                {
                    return None;
                }
                out.set_len(off + n);
            }
            let thru = out[off + n - 1][0] as i64;
            a = &a[a[..n].partition_point(|r| r[0] as i64 <= thru)..];
            b = &b[b[..n].partition_point(|r| r[0] as i64 <= thru)..];
        }
    }
    while let (Some(&x), Some(&y)) = (a.first(), b.first()) {
        if x[0] == y[0] && x[1] != y[1] {
            return None;
        }
        if x[0] as i64 <= y[0] as i64 {
            out.push(x);
            a = &a[1..];
            if x[0] == y[0] {
                b = &b[1..];
            }
        } else {
            out.push(y);
            b = &b[1..];
        }
    }
    out.extend_from_slice(a);
    out.extend_from_slice(b);
    Some(out)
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

pub fn intervals(rows: &mut Vec<crate::model::Point>) {
    #[cfg(zero_native)]
    if rows.len() >= 32 && super::enabled() && select_intervals(rows).is_some() {
        return;
    }
    let mut end = i128::MIN;
    rows.retain(|p| {
        let s = p.as_ref();
        if (s.start_ns() as i128) < end {
            return false;
        }
        end = s.end_ns();
        true
    });
}

#[cfg(zero_native)]
fn select_intervals(rows: &mut Vec<crate::model::Point>) -> Option<()> {
    let (mut masks, mut pairs, mut st, mut same) = (
        smallvec::SmallVec::<[u64; 16]>::new(),
        [[0; 2]; 64],
        [0; 2],
        true,
    );
    for g in rows.chunks(64) {
        for (p, dst) in g.iter().zip(&mut pairs) {
            let s = p.as_ref();
            *dst = [s.start_ns(), u64::try_from(s.end_ns()).ok()?];
        }
        called!(INTERVALS);
        unsafe {
            ffi::zm_intervals(pairs.as_ptr(), g.len() * 16, &mut st);
        }
        same &= st[1].count_ones() as usize == g.len();
        masks.push(st[1]);
    }
    if !same {
        let mut i = 0;
        rows.retain(|_| {
            let keep = masks[i / 64] & (1 << (i % 64)) != 0;
            i += 1;
            keep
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
