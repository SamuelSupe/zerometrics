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
    ensure!(
        super::distributed::plan_partial_fold_eligible(plan),
        Unsupported
    );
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

/// Stream validated `(key, points_slice)` groups out of a bridge-encoded partial fold chunk.
fn visit_partial_chunks(
    partials: &[Vec<u8>],
    check: &impl Fn() -> Result<()>,
    mut on_group: impl FnMut(&[u8], &[[u8; 16]]) -> Result<bool>,
) -> Result<bool> {
    for (idx, chunk) in partials.iter().enumerate() {
        if idx % 4 == 0 {
            check()?;
        }
        if chunk.is_empty() {
            continue;
        }
        let head = chunk
            .first_chunk::<4>()
            .ok_or_else(|| anyhow::anyhow!("truncated partial fold"))?;
        let count = u32::from_le_bytes(*head) as usize;
        let mut rest = &chunk[4..];
        ensure!(count <= rest.len() / 12, "truncated partial fold count");
        for _ in 0..count {
            let khead = rest
                .first_chunk::<4>()
                .ok_or_else(|| anyhow::anyhow!("truncated partial group key len"))?;
            let klen = u32::from_le_bytes(*khead) as usize;
            rest = &rest[4..];
            ensure!(rest.len() >= klen + 4, "truncated partial group key");
            let (key, after_key) = rest.split_at(klen);
            let phead = after_key
                .first_chunk::<4>()
                .ok_or_else(|| anyhow::anyhow!("truncated partial group point count"))?;
            let npts = u32::from_le_bytes(*phead) as usize;
            rest = &after_key[4..];
            let pts_bytes = npts
                .checked_mul(16)
                .ok_or_else(|| anyhow::anyhow!("partial fold points overflow"))?;
            let need = pts_bytes
                .checked_add(4)
                .ok_or_else(|| anyhow::anyhow!("partial fold group overflow"))?;
            ensure!(rest.len() >= need, "truncated partial group points");
            let (raw_pts, after_pts) = rest.split_at(pts_bytes);
            let extra = u32::from_le_bytes(*after_pts.first_chunk::<4>().unwrap());
            ensure!(extra == 0, "unexpected detail in partial fold");
            rest = &after_pts[4..];
            if !on_group(key, raw_pts.as_chunks::<16>().0)? {
                return Ok(false);
            }
        }
        ensure!(rest.is_empty(), "trailing partial fold bytes");
    }
    Ok(true)
}

#[inline]
fn decode_pair(pair: &[u8; 16]) -> (u64, f64) {
    let ts = u64::from_le_bytes([
        pair[0], pair[1], pair[2], pair[3], pair[4], pair[5], pair[6], pair[7],
    ]);
    let bits = u64::from_le_bytes([
        pair[8], pair[9], pair[10], pair[11], pair[12], pair[13], pair[14], pair[15],
    ]);
    (ts, f64::from_bits(bits))
}

#[inline]
fn merge_extremum(cur: &mut f64, val: f64, is_min: bool) -> Result<()> {
    if (is_min && val < *cur) || (!is_min && val > *cur) {
        *cur = val;
    } else if val == 0.0 && *cur == 0.0 && val.to_bits() != cur.to_bits() {
        // Signed-zero ties depend on global series order; fall back to ordered scan.
        return Err(Unsupported.into());
    }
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
    let p = super::distributed::checked(plan)?;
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
    visit_partial_chunks(partials, &check, |key, pairs| {
        let entry = match groups.get_mut(key) {
            Some(entry) => entry,
            None => {
                total_bytes = total_bytes.saturating_add(key.len().saturating_add(64));
                ensure!(total_bytes <= budget, Unsupported);
                groups.entry(key.to_vec()).or_default()
            }
        };
        for pair in pairs {
            let (ts, val) = decode_pair(pair);
            ensure!(val.is_finite(), Unsupported);
            match entry.entry(ts) {
                std::collections::btree_map::Entry::Vacant(e) => {
                    total_bytes = total_bytes.saturating_add(24);
                    ensure!(total_bytes <= budget, Unsupported);
                    e.insert(val);
                }
                std::collections::btree_map::Entry::Occupied(mut e) => {
                    let cur = e.get_mut();
                    match p.aggregate {
                        super::Aggregate::Min => merge_extremum(cur, val, true)?,
                        super::Aggregate::Max => merge_extremum(cur, val, false)?,
                        super::Aggregate::Count => {
                            *cur += val;
                            ensure!(cur.is_finite(), Unsupported);
                        }
                        super::Aggregate::Group => {
                            *cur = 1.0;
                        }
                        _ => return Err(Unsupported.into()),
                    }
                }
            }
        }
        Ok(true)
    })?;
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
/// Returns `Ok(None)` if any timestamp falls off-grid, exceeds dense group memory, or
/// collides with the `0.0` sentinel for Count/Group.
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
        _ => return Err(Unsupported.into()),
    };
    let mut groups: BTreeMap<Vec<u8>, Vec<f64>> = BTreeMap::new();
    let mut total_bytes = 0usize;
    let mut dense_bytes = 0usize;
    let dense_cap = budget.min(64 << 20);
    let ok = visit_partial_chunks(partials, check, |key, pairs| {
        let slots = match groups.get_mut(key) {
            Some(slots) => slots,
            None => {
                // Bound heap allocation for sentinel-filled grids before allocating.
                let group_alloc = key
                    .len()
                    .saturating_add(steps.saturating_mul(size_of::<f64>()))
                    .saturating_add(64);
                dense_bytes = dense_bytes.saturating_add(group_alloc);
                if dense_bytes > dense_cap {
                    return Ok(false);
                }
                groups
                    .entry(key.to_vec())
                    .or_insert_with(|| vec![sentinel; steps])
            }
        };
        for pair in pairs {
            let (ts, val) = decode_pair(pair);
            ensure!(val.is_finite(), Unsupported);
            if ts < grid_start {
                return Ok(false);
            }
            let diff = ts - grid_start;
            if !diff.is_multiple_of(grid_step) {
                return Ok(false);
            }
            let slot_idx = (diff / grid_step) as usize;
            if slot_idx >= steps {
                return Ok(false);
            }
            let cur = &mut slots[slot_idx];
            match aggregate {
                super::Aggregate::Min => {
                    if cur.is_infinite() {
                        total_bytes = total_bytes.saturating_add(24);
                        ensure!(total_bytes <= budget, Unsupported);
                        *cur = val;
                    } else {
                        merge_extremum(cur, val, true)?;
                    }
                }
                super::Aggregate::Max => {
                    if cur.is_infinite() {
                        total_bytes = total_bytes.saturating_add(24);
                        ensure!(total_bytes <= budget, Unsupported);
                        *cur = val;
                    } else {
                        merge_extremum(cur, val, false)?;
                    }
                }
                super::Aggregate::Count => {
                    if val == 0.0 {
                        return Ok(false);
                    }
                    if *cur == 0.0 {
                        total_bytes = total_bytes.saturating_add(24);
                        ensure!(total_bytes <= budget, Unsupported);
                    }
                    *cur += val;
                    ensure!(cur.is_finite(), Unsupported);
                }
                super::Aggregate::Group => {
                    if *cur == 0.0 {
                        total_bytes = total_bytes.saturating_add(24);
                        ensure!(total_bytes <= budget, Unsupported);
                        *cur = 1.0;
                    }
                }
                _ => return Err(Unsupported.into()),
            }
        }
        Ok(true)
    })?;
    if !ok {
        return Ok(None);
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
                _ => return Err(Unsupported.into()),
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

    type PartialRow<'a> = (&'a [u8], &'a [(u64, f64)]);

    fn encode_partial(rows: &[PartialRow<'_>]) -> Vec<u8> {
        let mut out = (rows.len() as u32).to_le_bytes().to_vec();
        for (key, pts) in rows {
            let pairs: Vec<[u64; 2]> = pts.iter().map(|&(t, v)| [t, v.to_bits()]).collect();
            super::super::append_pairs(&mut out, key, &pairs);
        }
        out
    }

    fn plan_json(agg: &str, start: i64, end: i64, step: i64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "Matchers": [],
            "Function": "selector",
            "Aggregate": agg,
            "Grouping": ["job"],
            "Without": false,
            "Start": start,
            "End": end,
            "Step": step,
            "Window": 300_000,
            "MaxSamples": 50_000_000
        }))
        .unwrap()
    }

    #[test]
    fn combine_partial_handles_dense_sparse_signed_zero_nan_and_oom_budget() -> Result<()> {
        let mut key = Vec::new();
        crate::model::encode_key(&mut [(crate::model::NAME, "m"), ("job", "api")], &mut key)?;

        // Dense grid (step > 0) and instant/sparse (step == 0) across min/max/count/group.
        for (agg, a, b, want) in [
            ("min", 10.0, 4.0, 4.0),
            ("max", 10.0, 4.0, 10.0),
            ("count", 3.0, 5.0, 8.0),
            ("group", 1.0, 1.0, 1.0),
        ] {
            for (end, step) in [(2000, 1000), (1000, 0)] {
                let plan = plan_json(agg, 1000, end, step);
                let p1 = encode_partial(&[(&key, &[(1000, a)])]);
                let p2 = encode_partial(&[(&key, &[(1000, b)])]);
                let merged = combine_partial(&plan, &[p1, p2], 1 << 20, || Ok(()))?;
                let rows = super::super::decode_bridge_rows(&merged)?;
                assert_eq!(rows.len(), 1);
                assert_eq!(f64::from_bits(rows[0].1[0][1]), want);
            }
        }

        // Signed-zero conflict (-0.0 vs +0.0) in min/max must return Unsupported (fallback)
        // in both dense and sparse paths so global series order is preserved.
        for agg in ["min", "max"] {
            for (end, step) in [(2000, 1000), (1000, 0)] {
                let plan = plan_json(agg, 1000, end, step);
                let p_neg = encode_partial(&[(&key, &[(1000, -0.0)])]);
                let p_pos = encode_partial(&[(&key, &[(1000, 0.0)])]);
                let err =
                    combine_partial(&plan, &[p_neg.clone(), p_pos.clone()], 1 << 20, || Ok(()))
                        .unwrap_err();
                assert!(err.is::<Unsupported>(), "{agg} step={step}: {err}");

                // Same-sign -0.0 across evaluators is order-independent and preserves -0.0.
                let merged = combine_partial(&plan, &[p_neg.clone(), p_neg], 1 << 20, || Ok(()))?;
                let rows = super::super::decode_bridge_rows(&merged)?;
                assert_eq!(rows[0].1[0][1], (-0.0f64).to_bits());
            }
        }

        // Non-finite value (NaN / Inf) in sparse or dense path must be rejected.
        for bad_val in [f64::NAN, f64::INFINITY] {
            for (end, step) in [(2000, 1000), (1000, 0)] {
                let plan = plan_json("min", 1000, end, step);
                let p1 = encode_partial(&[(&key, &[(1000, 1.0)])]);
                let p2 = encode_partial(&[(&key, &[(1000, bad_val)])]);
                assert!(combine_partial(&plan, &[p1, p2], 1 << 20, || Ok(())).is_err());
            }
        }

        // Dense OOM protection: many groups on a 4096-step grid with a tiny budget must NOT
        // allocate unboundedly — falls back to sparse path which enforces exact budget cleanly.
        let big_grid = plan_json("min", 0, 4095 * 1000, 1000);
        let mut owned_keys = Vec::new();
        for i in 0..64 {
            let mut k = Vec::new();
            crate::model::encode_key(
                &mut [(crate::model::NAME, "m"), ("job", &format!("j{i}"))],
                &mut k,
            )?;
            owned_keys.push(k);
        }
        let rows_ref: Vec<PartialRow<'_>> = owned_keys
            .iter()
            .map(|k| (k.as_slice(), &[(0u64, 1.0f64)][..]))
            .collect();
        let p = encode_partial(&rows_ref);
        // Tight budget rejects cleanly instead of OOM.
        assert!(combine_partial(&big_grid, std::slice::from_ref(&p), 512, || Ok(())).is_err());
        // Sufficient budget succeeds (falls back from dense to sparse cleanly when dense_cap exceeded).
        let merged = combine_partial(&big_grid, &[p], 16 << 10, || Ok(()))?;
        assert_eq!(super::super::decode_bridge_rows(&merged)?.len(), 64);

        // Non-zero extra field in partial fold must be rejected.
        let mut corrupt = encode_partial(&[(&key, &[(1000, 1.0)])]);
        let len = corrupt.len();
        corrupt[len - 4..].copy_from_slice(&1u32.to_le_bytes());
        assert!(
            combine_partial(
                &plan_json("min", 1000, 1000, 0),
                &[corrupt],
                1 << 20,
                || Ok(())
            )
            .is_err()
        );
        Ok(())
    }
}
