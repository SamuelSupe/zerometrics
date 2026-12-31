//! Deterministic replica timestamp/value tie-breaking and Delta history reconciliation.
use crate::model::Point;
use anyhow::{Context, Result, ensure};
use std::cmp::Ordering;

pub fn value_order(a: &Point, b: &Point) -> Ordering {
    let stale = crate::kernel::STALE_BITS;
    (a.bits == stale)
        .cmp(&(b.bits == stale))
        .then_with(|| a.bits.cmp(&b.bits))
        .then_with(|| a.detail.cmp(&b.detail))
}

fn select_winner(all: &mut [Point], mut pos: usize, end: usize, out: usize) {
    let (mut winner, mut n) = (pos, 0);
    while pos < end {
        let first = pos;
        pos += 1;
        while pos < end && all[pos] == all[first] {
            pos += 1;
        }
        if pos - first >= n {
            winner = first;
            n = pos - first;
        }
    }
    all.swap(out, winner);
}

/// Prefer the most common exact encoding. Ties prefer an explicit stale
/// marker, then the highest unsigned value bits and detail bytes. Do not
/// filter or compare NaNs using floating-point operators.
pub fn points(mut all: Vec<Point>) -> Result<Vec<Point>> {
    if all.len() <= 1 {
        return Ok(all);
    }
    if !all.windows(2).all(|p| p[0].ts < p[1].ts) {
        all.sort_unstable_by(|a, b| a.ts.cmp(&b.ts).then_with(|| value_order(a, b)));
        let mut out = 0;
        let mut first = 0;
        let mut previous = !all[0].ts as u64;
        for start in (0..all.len()).step_by(64) {
            let end = all.len().min(start + 64);
            let mut mask = crate::kernel::distributed::run_starts(&all[start..end], previous);
            previous = all[end - 1].ts as u64;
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
        out += 1;
        all.truncate(out);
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

/// Owners expire data independently. A Delta boundary already includes every
/// interval through its end. Treating two such prefixes as raw, overlapping
/// intervals would keep the shorter one and lose the rest of the history.
pub fn history(
    mut samples: Vec<Point>,
    mut prefixes: Vec<Point>,
) -> Result<(Vec<Point>, Option<Point>)> {
    if !prefixes.iter().any(|p| p.as_ref().is_delta()) {
        return Ok((points(samples)?, points(prefixes)?.pop()));
    }
    ensure!(
        prefixes
            .iter()
            .chain(&samples)
            .all(|p| p.as_ref().is_delta()),
        "replicas disagree on Delta prefix temporality"
    );
    prefixes.sort_unstable_by_key(|p| p.ts);
    let latest = prefixes.pop().context("missing Delta prefix")?;
    ensure!(
        prefixes.iter().all(|p| p.ts < latest.ts || p == &latest),
        "conflicting cumulative Delta prefixes"
    );
    let end = latest.as_ref().end_ns();
    samples.retain(|p| p.ts > latest.ts && i128::from(p.as_ref().start_ns()) >= end);
    Ok((points(samples)?, Some(latest)))
}
