//! Deterministic replica timestamp/value tie-breaking and Delta history reconciliation.
use crate::model::Point;
use anyhow::{Context, Result, ensure};
use std::cmp::Ordering;

pub fn value_order(a: &Point, b: &Point) -> Ordering {
    let s = crate::kernel::STALE_BITS;
    (a.bits == s, a.bits, &a.detail).cmp(&(b.bits == s, b.bits, &b.detail))
}

fn select_winner(all: &mut [Point], mut pos: usize, end: usize, out: usize) {
    let (mut winner, mut best) = (pos, 0);
    while pos < end {
        let first = pos;
        while pos < end && all[pos] == all[first] {
            pos += 1;
        }
        if pos - first >= best {
            (winner, best) = (first, pos - first);
        }
    }
    all.swap(out, winner);
}

pub fn points(mut all: Vec<Point>) -> Result<Vec<Point>> {
    if all.len() <= 1 {
        return Ok(all);
    }
    if !all.windows(2).all(|p| p[0].ts < p[1].ts) {
        all.sort_unstable_by(|a, b| a.ts.cmp(&b.ts).then_with(|| value_order(a, b)));
        let (mut out, mut first, mut prev) = (0, 0, !all[0].ts as u64);
        for start in (0..all.len()).step_by(64) {
            let end = all.len().min(start + 64);
            let mut mask = crate::kernel::distributed::run_starts(&all[start..end], prev);
            prev = all[end - 1].ts as u64;
            while mask != 0 {
                let next = start + mask.trailing_zeros() as usize;
                mask &= mask - 1;
                if next != 0 {
                    select_winner(&mut all, first, next, out);
                    out += 1;
                }
                first = next;
            }
        }
        let end = all.len();
        select_winner(&mut all, first, end, out);
        all.truncate(out + 1);
    }
    let delta = all[0].as_ref().is_delta();
    ensure!(
        all.iter().all(|p| p.as_ref().is_delta() == delta),
        "replicas disagree on temporality"
    );
    if delta {
        crate::kernel::replicas::intervals(&mut all);
    }
    Ok(all)
}

pub fn history(
    mut samples: Vec<Point>,
    mut prefixes: Vec<Point>,
) -> Result<(Vec<Point>, Option<Point>)> {
    if !prefixes.iter().any(|p| p.as_ref().is_delta()) {
        ensure!(
            prefixes.is_empty() || samples.iter().all(|p| !p.as_ref().is_delta()),
            "replicas disagree on Delta prefix temporality"
        );
        return Ok((points(samples)?, points(prefixes)?.pop()));
    }
    ensure!(
        prefixes
            .iter()
            .chain(&samples)
            .all(|p| p.as_ref().is_delta()),
        "replicas disagree on Delta prefix temporality"
    );
    prefixes.sort_unstable_by_key(|p| p.as_ref().end_ns());
    let latest = prefixes.pop().context("missing Delta prefix")?;
    let end = latest.as_ref().end_ns();
    ensure!(
        prefixes
            .iter()
            .all(|p| p.as_ref().end_ns() < end || p == &latest),
        "conflicting cumulative Delta prefixes"
    );
    samples.retain(|p| p.as_ref().end_ns() > end && i128::from(p.as_ref().start_ns()) >= end);
    Ok((points(samples)?, Some(latest)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::DELTA, prop};

    fn delta_point(ts: i64, start_ns: u64, sub_ns: u32, v: f64) -> Point {
        let mut detail = vec![DELTA];
        detail.extend_from_slice(&start_ns.to_le_bytes());
        detail.extend_from_slice(&sub_ns.to_le_bytes());
        Point {
            ts,
            bits: v.to_bits(),
            detail: detail.into_boxed_slice(),
        }
    }

    #[test]
    fn prop_history_retains_sub_ms_delta_and_rejects_mixed_temporality() {
        prop::check(
            "history_sub_ms_delta_and_mixed_temporality",
            256,
            |r| {
                let ts = r.range_i64(10, 1_000_000);
                let p_sub = r.range_u64(0, 499_999) as u32;
                let gap = r.range_u64(0, 100_000) as u32;
                let dur = r.range_u64(1, 300_000) as u32;
                (ts, p_sub, gap, dur)
            },
            |&(ts, p_sub, gap, dur)| {
                let mut out = Vec::new();
                for s in prop::shrink_u64(u64::from(p_sub)) {
                    out.push((ts, s as u32, gap, dur));
                }
                for g in prop::shrink_u64(u64::from(gap)) {
                    out.push((ts, p_sub, g as u32, dur));
                }
                out
            },
            |&(ts, p_sub, gap, dur)| {
                let prefix_end_ns = (ts as u64) * 1_000_000 + u64::from(p_sub);
                let sample_start_ns = prefix_end_ns + u64::from(gap);
                let sample_sub = p_sub + gap + dur;
                let sample_ts = ts + i64::from(sample_sub / 1_000_000);
                let sample_sub = sample_sub % 1_000_000;
                let prefix = delta_point(ts, prefix_end_ns - 1000, p_sub, 10.0);
                let sample = delta_point(sample_ts, sample_start_ns, sample_sub, 5.0);
                let (kept, latest) = history(vec![sample.clone()], vec![prefix.clone()])
                    .map_err(|e| e.to_string())?;
                if latest.as_ref() != Some(&prefix) || kept != vec![sample.clone()] {
                    return Err(format!("dropped valid sub-ms delta sample: kept={kept:?}"));
                }
                // Non-delta prefix with delta sample must be rejected as mixed temporality!
                let non_delta_prefix = Point {
                    ts,
                    bits: 1.0f64.to_bits(),
                    detail: Box::new([]),
                };
                if history(vec![sample], vec![non_delta_prefix]).is_ok() {
                    return Err("accepted mixed non-delta prefix + delta sample".to_owned());
                }
                Ok(())
            },
        );
    }
}
