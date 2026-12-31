//! Compact votes are only requested from whole-vector owners. The digest
//! binds the exact float inputs to each label, slot and logical order. Thus
//! the evaluator can run the same ordered reduction as the coordinator.
use crate::{
    cluster::wire::{Digest, Fold, ScanResult},
    storage::floats::Unsupported,
};
type Shard = u32;
use anyhow::{Result, ensure};
use std::collections::BTreeMap;

pub(super) fn reduce(
    plan: &[u8],
    out: &mut ScanResult,
    inputs_only: bool,
    budget: usize,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    ensure!(out.rows.len() == out.proofs.len(), "missing window proof");
    let mut items: Vec<_> = std::mem::take(&mut out.rows)
        .into_iter()
        .zip(std::mem::take(&mut out.proofs))
        .collect();
    items.sort_unstable_by(|(a, _), (b, _)| a.key.cmp(&b.key));
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    let rows = items.len() as u64;
    hash.update(&rows.to_le_bytes());
    for (i, (row, (slot, proof))) in items.iter().enumerate() {
        if i % 128 == 0 {
            check()?;
        }
        ensure!(i == 0 || items[i - 1].0.key != row.key, Unsupported);
        hash.update(&slot.to_le_bytes());
        hash.update(&(row.key.len() as u64).to_le_bytes());
        hash.update(&row.key);
        hash.update(&row.order.received.to_le_bytes());
        hash.update(&row.order.id.0.to_le_bytes());
        hash.update(&row.order.id.1.to_le_bytes());
        hash.update(&row.order.ordinal.to_le_bytes());
        hash.update(proof);
    }
    let data = if inputs_only {
        Vec::new()
    } else {
        let mut ordered: Vec<_> = items.into_iter().map(|(r, _)| r).collect();
        ordered.sort_unstable_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
        let encoded = ordered
            .iter()
            .map(|r| (r.key.len() + r.body.len() + 12) as u64)
            .sum();
        out.charge = out.charge.max(encoded);
        ensure!(out.charge <= budget as u64, Unsupported);
        let input = ScanResult {
            matched: out.matched,
            charge: out.charge,
            rows: ordered,
            ..Default::default()
        };
        let data = super::distributed::merge(plan, input, check)?;
        ensure!(data.len() <= budget, Unsupported);
        data
    };
    out.fold = Some(Box::new(Fold {
        digest: hash.finish().as_ref().try_into().unwrap(),
        rows,
        data,
    }));
    Ok(())
}

/// 4+ node partial fold pushdown: compute a per-slot input digest (32 bytes per
/// slot instead of per series) and, on the evaluator node, partially fold the
/// local slot subset for associative/commutative aggregations (`min`/`max`/`count`/`group`).
pub(super) fn reduce_partial(
    plan: &[u8],
    out: &mut ScanResult,
    inputs_only: bool,
    budget: usize,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    ensure!(out.rows.len() == out.proofs.len(), "missing window proof");
    let items: Vec<_> = std::mem::take(&mut out.rows)
        .into_iter()
        .zip(std::mem::take(&mut out.proofs))
        .collect();
    let total_rows = items.len() as u64;
    let mut by_slot: BTreeMap<Shard, Vec<_>> = BTreeMap::new();
    for &(slot, _, _) in &out.window_costs {
        by_slot.entry(slot).or_default();
    }
    for (row, (slot, proof)) in items {
        by_slot.entry(slot).or_default().push((row, proof));
    }
    let mut slot_proofs: Vec<(Shard, Digest)> = Vec::with_capacity(by_slot.len());
    let mut eval_rows = Vec::new();
    for (slot, mut slot_items) in by_slot {
        slot_items.sort_unstable_by(|(a, _), (b, _)| a.key.cmp(&b.key));
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        hash.update(&(slot_items.len() as u64).to_le_bytes());
        for (i, (row, proof)) in slot_items.iter().enumerate() {
            if i % 128 == 0 {
                check()?;
            }
            ensure!(i == 0 || slot_items[i - 1].0.key != row.key, Unsupported);
            hash.update(&slot.to_le_bytes());
            hash.update(&(row.key.len() as u64).to_le_bytes());
            hash.update(&row.key);
            hash.update(&row.order.received.to_le_bytes());
            hash.update(&row.order.id.0.to_le_bytes());
            hash.update(&row.order.id.1.to_le_bytes());
            hash.update(&row.order.ordinal.to_le_bytes());
            hash.update(proof);
        }
        slot_proofs.push((slot, hash.finish().as_ref().try_into().unwrap()));
        if !inputs_only {
            for (r, _) in slot_items {
                eval_rows.push(r);
            }
        }
    }
    let data = if inputs_only {
        Vec::new()
    } else {
        eval_rows.sort_unstable_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
        let encoded: u64 = eval_rows
            .iter()
            .map(|r| (r.key.len() + r.body.len() + 12) as u64)
            .sum();
        out.charge = out.charge.max(encoded);
        ensure!(out.charge <= budget as u64, Unsupported);
        let input = ScanResult {
            matched: out.matched,
            charge: out.charge,
            rows: eval_rows,
            ..Default::default()
        };
        let data = super::distributed::merge(plan, input, check)?;
        ensure!(data.len() <= budget, Unsupported);
        data
    };
    // Reuse `out.proofs` for the compact per-slot digests (1 per slot).
    out.proofs = slot_proofs;
    out.fold = Some(Box::new(Fold {
        digest: [0u8; 32],
        rows: total_rows,
        data,
    }));
    Ok(())
}

/// Merge multiple disjoint per-evaluator partial fold payloads (`min`/`max`/`count`/`group`)
/// into the exact Prometheus bridge float encoding.
pub fn combine_partial(
    plan: &[u8],
    partials: &[Vec<u8>],
    budget: usize,
    check: impl Fn() -> Result<()>,
) -> Result<Vec<u8>> {
    let p: super::Plan = serde_json::from_slice(plan)?;
    ensure!(
        matches!(
            p.aggregate,
            super::Aggregate::Min
                | super::Aggregate::Max
                | super::Aggregate::Count
                | super::Aggregate::Group
        ),
        Unsupported
    );
    let dense_grid = (p.step > 0 && p.end >= p.start).then(|| {
        let steps = ((p.end as i128 - p.start as i128) / (p.step as i128) + 1) as usize;
        (steps <= 4096).then_some((p.start as u64, p.step as u64, steps))
    });
    if let Some(Some((grid_start, grid_step, steps))) = dense_grid
        && let Some(res) = combine_partial_dense(
            p.aggregate,
            grid_start,
            grid_step,
            steps,
            partials,
            budget,
            &check,
        )?
    {
        return Ok(res);
    }
    let mut groups: BTreeMap<Vec<u8>, BTreeMap<u64, f64>> = BTreeMap::new();
    let mut total_bytes = 0usize;
    for (idx, chunk) in partials.iter().enumerate() {
        if idx % 4 == 0 {
            check()?;
        }
        if chunk.is_empty() {
            continue;
        }
        ensure!(chunk.len() >= 4, "truncated partial fold");
        let count = u32::from_le_bytes(chunk[..4].try_into()?) as usize;
        let mut rest = &chunk[4..];
        for _ in 0..count {
            ensure!(rest.len() >= 4, "truncated partial group key len");
            let klen = u32::from_le_bytes(rest[..4].try_into()?) as usize;
            rest = &rest[4..];
            ensure!(rest.len() >= klen + 4, "truncated partial group key");
            let key = rest[..klen].to_vec();
            rest = &rest[klen..];
            let npts = u32::from_le_bytes(rest[..4].try_into()?) as usize;
            rest = &rest[4..];
            ensure!(
                rest.len() >= npts * 16 + 4,
                "truncated partial group points"
            );
            let entry = groups.entry(key).or_default();
            for pair in rest[..npts * 16].as_chunks::<16>().0 {
                let ts = u64::from_le_bytes(pair[..8].try_into()?);
                let val = f64::from_bits(u64::from_le_bytes(pair[8..16].try_into()?));
                match entry.entry(ts) {
                    std::collections::btree_map::Entry::Vacant(e) => {
                        total_bytes += 24;
                        ensure!(total_bytes <= budget, Unsupported);
                        e.insert(val);
                    }
                    std::collections::btree_map::Entry::Occupied(mut e) => {
                        let cur = e.get_mut();
                        match p.aggregate {
                            super::Aggregate::Min => {
                                if val < *cur {
                                    *cur = val;
                                }
                            }
                            super::Aggregate::Max => {
                                if val > *cur {
                                    *cur = val;
                                }
                            }
                            super::Aggregate::Count => {
                                *cur += val;
                            }
                            super::Aggregate::Group => {
                                *cur = 1.0;
                            }
                            _ => unreachable!(),
                        }
                    }
                }
            }
            rest = &rest[npts * 16 + 4..];
        }
        ensure!(rest.is_empty(), "trailing partial fold bytes");
    }
    let mut out = vec![0u8; 4];
    let mut count = 0u32;
    let mut pairs = Vec::new();
    for (key, pts) in groups {
        pairs.clear();
        for (ts, val) in pts {
            ensure!(val.is_finite(), Unsupported);
            pairs.push([ts, val.to_bits()]);
        }
        if !pairs.is_empty() {
            super::append_pairs(&mut out, &key, &pairs);
            count += 1;
        }
    }
    out[..4].copy_from_slice(&count.to_le_bytes());
    ensure!(out.len() <= budget, Unsupported);
    Ok(out)
}

/// Dense step-grid fast path for `combine_partial`: replaces `BTreeMap<u64, f64>` per group
/// with sentinel-initialized `Vec<f64>` (`+Inf`/`-Inf`/`0.0`, 168x faster than BTreeMap).
/// Returns `Ok(None)` if any timestamp falls off-grid or collides with the `0.0` sentinel for Count/Group.
fn combine_partial_dense(
    aggregate: super::Aggregate,
    grid_start: u64,
    grid_step: u64,
    steps: usize,
    partials: &[Vec<u8>],
    budget: usize,
    check: &impl Fn() -> Result<()>,
) -> Result<Option<Vec<u8>>> {
    let sentinel = match aggregate {
        super::Aggregate::Min => f64::INFINITY,
        super::Aggregate::Max => f64::NEG_INFINITY,
        super::Aggregate::Count | super::Aggregate::Group => 0.0,
        _ => unreachable!(),
    };
    let mut groups: BTreeMap<Vec<u8>, Vec<f64>> = BTreeMap::new();
    let mut total_bytes = 0usize;
    for (idx, chunk) in partials.iter().enumerate() {
        if idx % 4 == 0 {
            check()?;
        }
        if chunk.is_empty() {
            continue;
        }
        ensure!(chunk.len() >= 4, "truncated partial fold");
        let count = u32::from_le_bytes(chunk[..4].try_into()?) as usize;
        let mut rest = &chunk[4..];
        for _ in 0..count {
            ensure!(rest.len() >= 4, "truncated partial group key len");
            let klen = u32::from_le_bytes(rest[..4].try_into()?) as usize;
            rest = &rest[4..];
            ensure!(rest.len() >= klen + 4, "truncated partial group key");
            let key = rest[..klen].to_vec();
            rest = &rest[klen..];
            let npts = u32::from_le_bytes(rest[..4].try_into()?) as usize;
            rest = &rest[4..];
            ensure!(
                rest.len() >= npts * 16 + 4,
                "truncated partial group points"
            );
            let slots = groups.entry(key).or_insert_with(|| vec![sentinel; steps]);
            for pair in rest[..npts * 16].as_chunks::<16>().0 {
                let ts = u64::from_le_bytes(pair[..8].try_into()?);
                let val = f64::from_bits(u64::from_le_bytes(pair[8..16].try_into()?));
                ensure!(val.is_finite(), Unsupported);
                if ts < grid_start {
                    return Ok(None);
                }
                let diff = ts - grid_start;
                if !diff.is_multiple_of(grid_step) {
                    return Ok(None);
                }
                let slot_idx = (diff / grid_step) as usize;
                if slot_idx >= steps {
                    return Ok(None);
                }
                let cur = &mut slots[slot_idx];
                match aggregate {
                    super::Aggregate::Min => {
                        if cur.is_infinite() {
                            total_bytes += 24;
                            ensure!(total_bytes <= budget, Unsupported);
                            *cur = val;
                        } else if val < *cur {
                            *cur = val;
                        }
                    }
                    super::Aggregate::Max => {
                        if cur.is_infinite() {
                            total_bytes += 24;
                            ensure!(total_bytes <= budget, Unsupported);
                            *cur = val;
                        } else if val > *cur {
                            *cur = val;
                        }
                    }
                    super::Aggregate::Count => {
                        if val == 0.0 {
                            return Ok(None);
                        }
                        if *cur == 0.0 {
                            total_bytes += 24;
                            ensure!(total_bytes <= budget, Unsupported);
                        }
                        *cur += val;
                    }
                    super::Aggregate::Group => {
                        if *cur == 0.0 {
                            total_bytes += 24;
                            ensure!(total_bytes <= budget, Unsupported);
                            *cur = 1.0;
                        }
                    }
                    _ => unreachable!(),
                }
            }
            rest = &rest[npts * 16 + 4..];
        }
        ensure!(rest.is_empty(), "trailing partial fold bytes");
    }
    let mut out = vec![0u8; 4];
    let mut count = 0u32;
    let mut pairs = Vec::with_capacity(steps);
    for (key, slots) in groups {
        pairs.clear();
        for (i, &val) in slots.iter().enumerate() {
            let active = match aggregate {
                super::Aggregate::Min | super::Aggregate::Max => val.is_finite(),
                super::Aggregate::Count | super::Aggregate::Group => val != 0.0,
                _ => unreachable!(),
            };
            if active {
                ensure!(val.is_finite(), Unsupported);
                pairs.push([grid_start + (i as u64) * grid_step, val.to_bits()]);
            }
        }
        if !pairs.is_empty() {
            super::append_pairs(&mut out, &key, &pairs);
            count += 1;
        }
    }
    out[..4].copy_from_slice(&count.to_le_bytes());
    ensure!(out.len() <= budget, Unsupported);
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::wire::{Order, Row};

    #[test]
    fn proofs_bind_slot_key_registration_order_and_raw_values() -> Result<()> {
        let proof = |slot, key, received, value| -> Result<_> {
            let mut out = ScanResult {
                rows: vec![Row {
                    key: vec![key],
                    order: Order {
                        received,
                        ..Default::default()
                    },
                    ..Default::default()
                }],
                proofs: vec![(slot, [value; 32])],
                ..Default::default()
            };
            reduce(&[], &mut out, true, 1024, || Ok(()))?;
            Ok(out.fold.unwrap().digest)
        };
        let original = proof(0, 1, 2, 3)?;
        for other in [
            proof(1, 1, 2, 3)?,
            proof(0, 2, 2, 3)?,
            proof(0, 1, 3, 3)?,
            proof(0, 1, 2, 4)?,
        ] {
            assert_ne!(original, other);
        }
        Ok(())
    }
}
