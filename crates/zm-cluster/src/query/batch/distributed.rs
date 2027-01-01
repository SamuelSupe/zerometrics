//! Storage-node float window pushdown and ordered cross-series reduction.
use super::windows::{check_param, window_lo};
use super::{Aggregate as A, Group, Plan, Slot, SlotExt, Windows, append_pairs};
use crate::cluster::machine::Lease;
use crate::cluster::wire::{self as w, ScanResult};
use crate::query::{Selector, distributed::plain_row};
use crate::storage::{SelectionLimit, floats::Unsupported};
use anyhow::{Context, Result, ensure};
use std::{collections::HashMap, sync::Arc};

pub(super) fn checked(data: &[u8]) -> Result<Plan> {
    let p: Plan = serde_json::from_slice(data)?;
    let ok = p.window > 0 && p.step >= 0 && p.start >= 0 && p.end >= p.start;
    let ok = ok && p.end < i64::MAX - p.step && window_lo(p.start, p.window).is_some();
    let ok = ok && p.max_samples == 50_000_000 && (p.step > 0 || p.start == p.end);
    ensure!(ok, "invalid window plan");
    check_param(p.function, p.param)?;
    Ok(p)
}
pub fn window_bounds(data: &[u8]) -> Option<(i64, i64)> {
    let p = checked(data).ok()?;
    Some((window_lo(p.start, p.window)?, p.end))
}
fn check_window_budget(p: &Plan, steps: usize, matched: u64, charge: u64) -> Result<()> {
    let m = usize::try_from(matched).unwrap_or(usize::MAX);
    let ch = usize::try_from(charge).unwrap_or(usize::MAX);
    let inter = m.saturating_mul(steps).saturating_mul(8);
    let rem = p.max_samples.checked_sub(inter).ok_or(Unsupported)?;
    ensure!(ch.saturating_add(5) <= rem.saturating_mul(16), Unsupported);
    Ok(())
}
pub(crate) fn check_window_sample_budget(plan: &[u8], matched: u64, charge: u64) -> Result<()> {
    let p = checked(plan)?;
    check_window_budget(&p, Windows::new(&p)?.steps(), matched, charge)
}
pub fn plan_partial_fold_eligible(data: &[u8]) -> bool {
    checked(data).is_ok_and(|p| matches!(p.aggregate, A::Min | A::Max | A::Count | A::Group))
}
fn encode_window_body(g: &Group, steps: usize) -> Vec<u8> {
    let dense = g.3.is_empty() || g.3.iter().all(|&n| n == 1);
    let mut body = Vec::with_capacity(1 + steps * if dense { 8 } else { 12 });
    body.push(u8::from(dense));
    for (i, slot) in g.1.iter().enumerate() {
        if !dense && g.3[i] == 0 {
            continue;
        }
        if !dense {
            body.extend_from_slice(&(i as u32).to_le_bytes());
        }
        body.extend_from_slice(&slot.value.to_le_bytes());
    }
    body
}
pub(in crate::query) fn push(
    views: &[Arc<Lease>],
    (plan, version): (&[u8], u32),
    (bytes, series): (usize, usize),
    out: &mut ScanResult,
    memo: &super::WindowCache,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let mut p = checked(plan)?;
    check()?;
    let inputs_only = w::window_inputs_only(version);
    let key = memo.key(views, (plan, version), &p, (bytes, series));
    if key.as_ref().is_some_and(|k| memo.fill(k, out)) {
        return check();
    }
    let sel = Selector::remote(std::mem::take(&mut p.matchers))?;
    let mut windows = Windows::new(&p)?;
    let steps = windows.steps();
    let mut group = Group(vec![], vec![Slot::default(); steps], 0, vec![]);
    let (mut rem, mut produced, mut scratch, lo) = (bytes, 0usize, vec![], p.start - p.window + 1);
    #[cfg(target_endian = "big")]
    let mut buf = vec![];
    for view in views {
        let (before, s) = (rem, &view.snapshot);
        let lim = series.saturating_sub(out.matched as usize);
        let ids = s.try_matching(&sel.matchers, lim, |i, v| sel.matches(i, v), check)?;
        out.matched += ids.len() as u64;
        let m = out.matched as usize;
        ensure!(m <= series, SelectionLimit::Series(series));
        let budget_ok = m.saturating_mul(steps).saturating_mul(8) <= p.max_samples;
        ensure!(budget_ok, Unsupported);
        for batch in ids.chunks(1024) {
            check()?;
            let rows = s.float_rows(batch, lo, p.end, &mut rem, check)?;
            let keys = s.keys(batch);
            let o = view.orders.read();
            let orders: Vec<_> = batch.iter().map(|&id| o.get(id as usize)).collect();
            drop(o);
            for (j, ((order, row), key)) in orders.into_iter().zip(rows).zip(keys).enumerate() {
                if j % 32 == 0 {
                    check()?;
                }
                let Some(src) = row.input(&mut scratch) else {
                    continue;
                };
                let order = order.context("missing logical order")?;
                let klen = 12 + key.len();
                rem = rem.checked_sub(klen).ok_or(SelectionLimit::Memory)?;
                let pairs = src.pairs();
                #[cfg(target_endian = "little")]
                let input = crate::query::pair_bytes(pairs);
                #[cfg(target_endian = "big")]
                let input = {
                    buf.clear();
                    crate::query::pair_values(&mut buf, pairs);
                    &buf
                };
                out.proofs.push((view.ticket.shard, w::sha256(input)));
                let body = if inputs_only {
                    vec![]
                } else {
                    let span = src.into_span()?;
                    group.2 = 0;
                    group.3.clear();
                    group.1.fill(Slot::default());
                    windows.evaluate(&span, &mut group, check)?;
                    encode_window_body(&group, steps)
                };
                produced += key.len() + body.len() + 64;
                ensure!(produced <= bytes, Unsupported);
                out.rows.push(plain_row(order, key, body));
            }
        }
        let cost = (view.ticket.shard, ids.len() as u64, (before - rem) as u64);
        out.window_costs.push(cost);
    }
    out.charge = (bytes - rem) as u64;
    let partial = w::window_partial_folded(version);
    if partial || w::window_folded(version) {
        super::fold::reduce_impl(plan, out, (partial, inputs_only), bytes, check)?;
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
    let (mut by_key, mut groups) = (HashMap::<Vec<u8>, usize>::new(), Vec::<Group>::new());
    let (mut proj, mut gbytes, mut dense) = (vec![], 0usize, Vec::with_capacity(steps));
    for (index, row) in out.rows.into_iter().enumerate() {
        if index % 64 == 0 {
            check()?;
        }
        p.key(&row.key, &mut proj).map_err(|_| Unsupported)?;
        let idx = if let Some(&i) = by_key.get(&proj) {
            ensure!(p.aggregate != A::Plain, Unsupported);
            i
        } else {
            let i = groups.len();
            gbytes += steps * (size_of::<Slot>() + 4) + 2 * proj.len() + 160;
            ensure!(gbytes <= 64 << 20, Unsupported);
            let (sl, ns) = (vec![Slot::default(); steps], vec![0; steps]);
            groups.push(Group(proj.clone(), sl, 0, ns));
            by_key.insert(proj.clone(), i);
            i
        };
        let g = &mut groups[idx];
        ensure!(row.column_points == 0, "column body in a window reply");
        let (&mode, body) = row.body.split_first().context("missing window encoding")?;
        if mode == 1 {
            ensure!(body.len() == steps * 8, "incomplete dense window row");
            dense.clear();
            for w in body.as_chunks::<8>().0 {
                let v = f64::from_le_bytes(*w);
                ensure!(v.is_finite(), "non-finite window contribution");
                dense.push(v);
            }
            let sum_op = matches!(p.aggregate, A::Sum | A::Avg);
            if steps >= 64 && sum_op && g.3.iter().all(|&n| n != 0) {
                crate::kernel::steps::accumulate(&mut g.1, &dense);
                g.3.iter_mut().for_each(|n| *n += 1);
            } else {
                for ((slot, n), &v) in g.1.iter_mut().zip(&mut g.3).zip(&dense) {
                    *n += 1;
                    slot.push(p.aggregate, v, *n);
                }
            }
            continue;
        }
        let sparse_ok = mode == 0 && body.len() % 12 == 0;
        ensure!(sparse_ok, "corrupt sparse window row");
        let mut prev = None;
        for b in body.as_chunks::<12>().0 {
            let i = u32::from_le_bytes(b[..4].try_into()?) as usize;
            let v = f64::from_bits(u64::from_le_bytes(b[4..].try_into()?));
            let ok = i < steps && prev.is_none_or(|j| j < i) && v.is_finite();
            ensure!(ok, "invalid window response");
            prev = Some(i);
            g.3[i] += 1;
            g.1[i].push(p.aggregate, v, g.3[i]);
        }
    }
    let (mut bytes, mut count, mut pairs) = (vec![0; 4], 0u32, Vec::with_capacity(steps));
    for g in groups {
        pairs.clear();
        for (i, (slot, n)) in g.1.into_iter().zip(g.3).enumerate() {
            if n == 0 {
                continue;
            }
            let f = slot.finish(p.aggregate, n);
            ensure!(f.is_finite(), Unsupported);
            pairs.push([(p.start + i as i64 * p.step) as u64, f.to_bits()]);
        }
        if !pairs.is_empty() {
            append_pairs(&mut bytes, &g.0, &pairs);
            count += 1;
        }
    }
    bytes[..4].copy_from_slice(&count.to_le_bytes());
    Ok(bytes)
}
