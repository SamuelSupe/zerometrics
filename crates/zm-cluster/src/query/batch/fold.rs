//! Compact votes bind exact float inputs to each label, slot and logical order.
use super::Aggregate as A;
use crate::cluster::wire::{Digest, Fold, Row, ScanResult};
use crate::query::{split_pair, visit_plain_bridge_rows};
use crate::storage::floats::Unsupported;
use anyhow::{Result, ensure};
use std::collections::{BTreeMap, btree_map::Entry};
type Item = (Row, (u32, Digest));
fn digest_sorted_rows(items: &mut [Item], check: impl Fn() -> Result<()>) -> Result<Digest> {
    items.sort_unstable_by(|(a, _), (b, _)| a.key.cmp(&b.key));
    let mut h = ring::digest::Context::new(&ring::digest::SHA256);
    h.update(&(items.len() as u64).to_le_bytes());
    for (i, (r, (slot, proof))) in items.iter().enumerate() {
        if i % 128 == 0 {
            check()?;
        }
        ensure!(i == 0 || items[i - 1].0.key != r.key, Unsupported);
        h.update(&slot.to_le_bytes());
        h.update(&(r.key.len() as u64).to_le_bytes());
        h.update(&r.key);
        h.update(&r.order.received.to_le_bytes());
        h.update(&r.order.id.0.to_le_bytes());
        h.update(&r.order.id.1.to_le_bytes());
        h.update(&r.order.ordinal.to_le_bytes());
        h.update(proof);
    }
    Ok(h.finish().as_ref().try_into().unwrap())
}
pub(super) fn reduce_impl(
    plan: &[u8],
    out: &mut ScanResult,
    (partial, inputs_only): (bool, bool),
    budget: usize,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let ok = !partial || super::distributed::plan_partial_fold_eligible(plan);
    ensure!(ok, Unsupported);
    ensure!(out.rows.len() == out.proofs.len(), "missing window proof");
    let r_in = std::mem::take(&mut out.rows);
    let p_in = std::mem::take(&mut out.proofs);
    let mut items: Vec<Item> = r_in.into_iter().zip(p_in).collect();
    let rows = items.len() as u64;
    let (digest, mut eval_rows) = if !partial {
        let d = digest_sorted_rows(&mut items, check)?;
        let mut rs = vec![];
        if !inputs_only {
            rs = items.into_iter().map(|(r, _)| r).collect();
        }
        (d, rs)
    } else {
        let mut by_slot = BTreeMap::<u32, Vec<Item>>::new();
        for &(s, _, _) in &out.window_costs {
            by_slot.insert(s, vec![]);
        }
        for it in items {
            by_slot.entry(it.1.0).or_default().push(it);
        }
        let (mut proofs, mut rs) = (Vec::with_capacity(by_slot.len()), vec![]);
        for (slot, mut group) in by_slot {
            proofs.push((slot, digest_sorted_rows(&mut group, check)?));
            if !inputs_only {
                rs.extend(group.into_iter().map(|(r, _)| r));
            }
        }
        out.proofs = proofs;
        ([0u8; 32], rs)
    };
    let data = if inputs_only {
        vec![]
    } else {
        eval_rows.sort_unstable_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
        let mut enc = 0u64;
        for r in &eval_rows {
            enc += (r.key.len() + r.body.len() + 12) as u64;
        }
        out.charge = out.charge.max(enc);
        ensure!(out.charge <= budget as u64, Unsupported);
        let mut scan = ScanResult::default();
        (scan.matched, scan.charge, scan.rows) = (out.matched, out.charge, eval_rows);
        let data = super::distributed::merge(plan, scan, check)?;
        ensure!(data.len() <= budget, Unsupported);
        data
    };
    out.fold = Some(Box::new(Fold { digest, rows, data }));
    Ok(())
}
fn merge_agg(agg: A, cur: &mut f64, val: f64) -> Result<()> {
    match agg {
        A::Min | A::Max => {
            if (agg == A::Min && val < *cur) || (agg == A::Max && val > *cur) {
                *cur = val;
            } else if val == 0.0 && *cur == 0.0 && val.to_bits() != cur.to_bits() {
                return Err(Unsupported.into());
            }
        }
        A::Count => {
            *cur += val;
            ensure!(cur.is_finite(), Unsupported);
        }
        A::Group => *cur = 1.0,
        _ => return Err(Unsupported.into()),
    }
    Ok(())
}
/// Merge disjoint per-evaluator partial fold payloads (`min`/`max`/`count`/`group`).
pub fn combine_partial(
    plan: &[u8],
    partials: &[Vec<u8>],
    budget: usize,
    check: impl Fn() -> Result<()>,
) -> Result<Vec<u8>> {
    let p = super::distributed::checked(plan)?;
    let ok = matches!(p.aggregate, A::Min | A::Max | A::Count | A::Group);
    ensure!(ok, Unsupported);
    let (mut groups, mut total) = (BTreeMap::<Vec<u8>, BTreeMap<u64, f64>>::new(), 0usize);
    for (idx, chunk) in partials.iter().enumerate() {
        if idx % 4 == 0 {
            check()?;
        }
        if chunk.is_empty() {
            continue;
        }
        visit_plain_bridge_rows(chunk, |key, pairs| {
            let g = if let Some(e) = groups.get_mut(key) {
                e
            } else {
                total = total.saturating_add(key.len() + 64);
                ensure!(total <= budget, Unsupported);
                groups.entry(key.to_vec()).or_default()
            };
            for pair in pairs {
                let (ts, bits) = split_pair(pair);
                let val = f64::from_bits(bits);
                ensure!(val.is_finite(), Unsupported);
                match g.entry(ts) {
                    Entry::Vacant(e) => {
                        total = total.saturating_add(24);
                        ensure!(total <= budget, Unsupported);
                        e.insert(if p.aggregate == A::Group { 1.0 } else { val });
                    }
                    Entry::Occupied(mut e) => merge_agg(p.aggregate, e.get_mut(), val)?,
                }
            }
            Ok(true)
        })?;
    }
    let (mut out, mut count, mut pairs) = (vec![0u8; 4], 0u32, vec![]);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::wire::{Order, Row};

    fn reduce(
        plan: &[u8],
        out: &mut ScanResult,
        inputs_only: bool,
        budget: usize,
        check: impl Fn() -> Result<()> + Copy,
    ) -> Result<()> {
        reduce_impl(plan, out, (false, inputs_only), budget, check)
    }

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
