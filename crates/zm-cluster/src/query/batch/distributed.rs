//! A storage node computes whole windows for a *single* unprojected
//! stream. Cross-series reduction always uses logical series order, either
//! at the coordinator or at a storage node holding the entire vector.
use super::{Aggregate, Group, Plan, Slot, SlotExt, Windows, append_pairs};
use crate::{
    cluster::{
        machine::Lease,
        wire::{Row, ScanResult},
    },
    query::Selector,
    storage::floats::Unsupported,
};
use anyhow::{Context, Result, ensure};
use std::{collections::HashMap, sync::Arc};

pub(super) fn checked(data: &[u8]) -> Result<Plan> {
    let p: Plan = serde_json::from_slice(data)?;
    ensure!(
        p.window > 0
            && p.step >= 0
            && p.start >= 0
            && p.end >= p.start
            && p.end < i64::MAX - p.step
            && p.start
                .checked_sub(p.window)
                .and_then(|v| v.checked_add(1))
                .is_some()
            && p.max_samples == 50_000_000
            && (p.step > 0 || p.start == p.end),
        "invalid window plan"
    );
    match p.function {
        super::Function::QuantileOverTime => {
            ensure!(
                p.param
                    .is_some_and(|q| q.is_finite() && (0.0..=1.0).contains(&q)),
                Unsupported
            );
        }
        super::Function::PredictLinear => {
            ensure!(p.param.is_some_and(f64::is_finite), Unsupported);
        }
        _ => {}
    }
    Ok(p)
}

pub fn window_bounds(data: &[u8]) -> Option<(i64, i64)> {
    let plan = checked(data).ok()?;
    let lo = plan.start.checked_sub(plan.window)?.checked_add(1)?;
    Some((lo, plan.end))
}

fn check_window_budget(p: &Plan, steps: usize, matched: u64, charge: u64) -> Result<()> {
    let intermediate = usize::try_from(matched)
        .unwrap_or(usize::MAX)
        .saturating_mul(steps)
        .saturating_mul(8);
    let charge = usize::try_from(charge).unwrap_or(usize::MAX);
    ensure!(
        intermediate <= p.max_samples
            && charge.saturating_add(5) <= (p.max_samples - intermediate).saturating_mul(16),
        Unsupported
    );
    Ok(())
}

/// Enforce the global PromQL 50M intermediate sample budget across all merged
/// 4+ node partial-fold evaluators before accepting the combined fold payload.
pub(crate) fn check_window_sample_budget(plan: &[u8], matched: u64, charge: u64) -> Result<()> {
    let p = checked(plan)?;
    let steps = Windows::new(&p)?.steps();
    check_window_budget(&p, steps, matched, charge)
}

/// Associative and commutative aggregations (`min`, `max`, `count`, `group`) can
/// be partially folded on each storage node in 4+ node clusters with bit-identical
/// IEEE-754 results regardless of slot evaluation order.
pub fn plan_partial_fold_eligible(data: &[u8]) -> bool {
    checked(data).is_ok_and(|p| {
        matches!(
            p.aggregate,
            Aggregate::Min | Aggregate::Max | Aggregate::Count | Aggregate::Group
        )
    })
}

pub(in crate::query) fn push(
    views: &[Arc<Lease>],
    (plan, version): (&[u8], u32),
    bytes: usize,
    series: usize,
    out: &mut ScanResult,
    memo: &super::WindowCache,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let mut p = checked(plan)?;
    check()?;
    let inputs_only = crate::cluster::wire::window_inputs_only(version);
    let key = memo.key(views, (plan, version), &p, bytes, series);
    if key.as_ref().is_some_and(|k| memo.fill(k, out)) {
        return check();
    }
    let selector = Selector::remote(std::mem::take(&mut p.matchers))?;
    let mut windows = Windows::new(&p)?;
    let steps = windows.steps();
    let mut group = Group {
        key: vec![],
        slots: vec![Slot::default(); steps],
        uniform: 0,
        counts: vec![],
    };
    let mut remaining = bytes;
    let mut produced = 0usize;
    let mut scratch = vec![];
    #[cfg(target_endian = "big")]
    let mut buf = vec![];
    for view in views {
        let before = remaining;
        let s = &view.snapshot;
        let ids = s.try_matching(
            &selector.matchers,
            series.saturating_sub(out.matched as usize),
            |i, v| selector.matches(i, v),
            check,
        )?;
        out.matched += ids.len() as u64;
        ensure!(
            out.matched as usize <= series,
            crate::storage::SelectionLimit::Series(series)
        );
        ensure!(
            (out.matched as usize)
                .saturating_mul(steps)
                .saturating_mul(8)
                <= p.max_samples,
            Unsupported
        );
        for batch in ids.chunks(1024) {
            check()?;
            let rows = s.float_rows(batch, p.start - p.window + 1, p.end, &mut remaining, check)?;
            let keys = s.keys(batch);
            // Never hold the dictionary lock while expanding, hashing or
            // evaluating windows. Orders are immutable after registration.
            let orders: Vec<_> = {
                let orders = view.orders.read();
                batch.iter().map(|&id| orders.get(id as usize)).collect()
            };
            for (j, ((order, row), key)) in orders.into_iter().zip(rows).zip(keys).enumerate() {
                if j % 32 == 0 {
                    check()?;
                }
                let Some(source) = row.input(&mut scratch) else {
                    continue;
                };
                let order = order.context("missing logical order")?;
                remaining = remaining
                    .checked_sub(12 + key.len())
                    .ok_or(crate::storage::SelectionLimit::Memory)?;
                // Equal output windows alone do not prove equal inputs.
                // Only accept a pushed result for identical ordered bit streams.
                let pairs = source.pairs();
                #[cfg(target_endian = "little")]
                let input = crate::query::pair_bytes(pairs);
                #[cfg(target_endian = "big")]
                let input = {
                    buf.clear();
                    crate::query::pair_values(&mut buf, pairs);
                    &buf
                };
                out.proofs
                    .push((view.ticket.shard, crate::cluster::wire::sha256(input)));
                if inputs_only {
                    produced += key.len() + 64;
                    ensure!(produced <= bytes, Unsupported);
                    out.rows.push(Row {
                        order,
                        key,
                        ..Default::default()
                    });
                    continue;
                }
                // A proof alone cannot produce an answer. At least one
                // evaluator must validate these exact pairs for duplicates,
                // overflow and non-finite samples. Missing or mismatched
                // votes force a raw scan of the pinned snapshots.
                let span = source.into_span()?;
                group.uniform = 0;
                group.counts.clear();
                group.slots.fill(Slot::default());
                windows.evaluate(&span, &mut group, check)?;
                let dense = group.counts.is_empty() || group.counts.iter().all(|&n| n == 1);
                let mut body = Vec::with_capacity(1 + steps * if dense { 8 } else { 12 });
                body.push(u8::from(dense));
                for (i, slot) in group.slots.iter().enumerate() {
                    if !dense {
                        if group.counts[i] == 0 {
                            continue;
                        }
                        body.extend_from_slice(&(i as u32).to_le_bytes());
                    }
                    body.extend_from_slice(&slot.value.to_le_bytes());
                }
                produced += key.len() + body.len() + 64;
                ensure!(produced <= bytes, Unsupported);
                // Even an empty output may affect duplicate-label checks.
                out.rows.push(Row {
                    order,
                    key,
                    body,
                    column_points: 0,
                });
            }
        }
        out.window_costs.push((
            view.ticket.shard,
            ids.len() as u64,
            (before - remaining) as u64,
        ));
    }
    out.charge = (bytes - remaining) as u64;
    if crate::cluster::wire::window_folded(version) {
        super::fold::reduce(plan, out, inputs_only, bytes, check)?;
    } else if crate::cluster::wire::window_partial_folded(version) {
        super::fold::reduce_partial(plan, out, inputs_only, bytes, check)?;
    }
    if let Some(key) = key {
        check()?;
        memo.put(key, out, views);
    }
    Ok(())
}

pub(in crate::query) fn merge(
    plan: &[u8],
    out: ScanResult,
    check: impl Fn() -> Result<()>,
) -> Result<Vec<u8>> {
    let p = checked(plan)?;
    let steps = Windows::new(&p)?.steps();
    check_window_budget(&p, steps, out.matched, out.charge)?;
    let mut by_key = HashMap::<Vec<u8>, usize>::new();
    let mut groups: Vec<Group> = vec![];
    let mut projected = vec![];
    let mut group_bytes = 0;
    let mut dense = Vec::with_capacity(steps);
    for (index, row) in out.rows.into_iter().enumerate() {
        if index % 64 == 0 {
            check()?;
        }
        p.key(&row.key, &mut projected).map_err(|_| Unsupported)?;
        let idx = if let Some(&i) = by_key.get(&projected) {
            ensure!(p.aggregate != Aggregate::Plain, Unsupported);
            i
        } else {
            let i = groups.len();
            group_bytes += steps * (size_of::<Slot>() + 4) + 2 * projected.len() + 160;
            ensure!(group_bytes <= 64 << 20, Unsupported);
            groups.push(Group {
                key: projected.clone(),
                slots: vec![Slot::default(); steps],
                uniform: 0,
                counts: vec![0; steps],
            });
            by_key.insert(projected.clone(), i);
            i
        };
        let g = &mut groups[idx];
        ensure!(row.column_points == 0, "column body in a window reply");
        let (&mode, body) = row.body.split_first().context("missing window encoding")?;
        if mode == 1 {
            ensure!(body.len() == steps * 8, "incomplete dense window row");
            dense.clear();
            for word in body.as_chunks::<8>().0 {
                let value = f64::from_le_bytes(*word);
                ensure!(value.is_finite(), "non-finite window contribution");
                dense.push(value);
            }
            // Preserve the exact first value (including negative zero).
            // SIMD lanes are independent steps, never independent series.
            if steps >= 64
                && matches!(p.aggregate, Aggregate::Sum | Aggregate::Avg)
                && g.counts.iter().all(|n| *n != 0)
            {
                crate::kernel::steps::accumulate(&mut g.slots, &dense);
                for n in &mut g.counts {
                    *n += 1;
                }
            } else {
                for ((slot, n), &v) in g.slots.iter_mut().zip(&mut g.counts).zip(&dense) {
                    *n += 1;
                    slot.push(p.aggregate, v, *n);
                }
            }
            continue;
        }
        ensure!(
            mode == 0 && body.len() % 12 == 0,
            "corrupt sparse window row"
        );
        let mut previous = None;
        for b in body.as_chunks::<12>().0 {
            let i = u32::from_le_bytes(b[..4].try_into()?) as usize;
            let value = f64::from_bits(u64::from_le_bytes(b[4..].try_into()?));
            ensure!(
                i < steps && previous.is_none_or(|j| j < i) && value.is_finite(),
                "invalid window response"
            );
            previous = Some(i);
            g.counts[i] += 1;
            g.slots[i].push(p.aggregate, value, g.counts[i]);
        }
    }
    let mut bytes = vec![0; 4];
    let mut count = 0u32;
    let mut pairs = Vec::with_capacity(steps);
    for g in groups {
        pairs.clear();
        for (i, (slot, n)) in g.slots.into_iter().zip(g.counts).enumerate() {
            if n == 0 {
                continue;
            }
            let f = slot.finish(p.aggregate, n);
            ensure!(f.is_finite(), Unsupported);
            pairs.push([(p.start + i as i64 * p.step) as u64, f.to_bits()]);
        }
        if !pairs.is_empty() {
            append_pairs(&mut bytes, &g.key, &pairs);
            count += 1;
        }
    }
    bytes[..4].copy_from_slice(&count.to_le_bytes());
    Ok(bytes)
}
