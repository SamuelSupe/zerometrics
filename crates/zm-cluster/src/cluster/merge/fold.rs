//! Whole-vector and 4+ node partial-slot window reduction. Every participating
//! replica verifies exact per-slot input digests and accounting before accepting
//! any folded payload.
use crate::cluster::{
    config::Shard,
    wire::{Digest, Fold, ScanResult},
};
use crate::storage::SelectionLimit;
use anyhow::{Result, ensure};
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn combine(
    parts: Vec<ScanResult>,
    bytes: usize,
    series: usize,
    check: impl Fn() -> Result<()>,
) -> Result<ScanResult> {
    let mut result = ScanResult::default();
    for mut part in parts {
        check()?;
        let Some(vote) = part.fold.take() else {
            result.fallback = true;
            continue;
        };
        ensure!(
            part.rows.is_empty()
                && part.proofs.is_empty()
                && part
                    .window_costs
                    .iter()
                    .map(|c| c.0)
                    .eq(part.coverage.iter().map(|t| t.shard))
                && part.matched == part.window_costs.iter().map(|c| c.1).sum::<u64>()
                && part.charge >= part.window_costs.iter().map(|c| c.2).sum::<u64>()
                && vote.rows <= part.matched,
            "invalid whole-window accounting"
        );
        result.fallback |= part.fallback;
        result.coverage.append(&mut part.coverage);
        result.charge = result.charge.max(part.charge);
        result.matched = result.matched.max(part.matched);
        if let Some(prior) = &mut result.fold {
            if prior.digest != vote.digest
                || prior.rows != vote.rows
                || result.window_costs != part.window_costs
            {
                result.fallback = true;
            }
            if prior.data.is_empty() {
                prior.data = vote.data;
            } else if !vote.data.is_empty() && prior.data != vote.data {
                result.fallback = true;
            }
        } else {
            result.window_costs = part.window_costs;
            result.fold = Some(vote);
        }
    }
    if result.fold.as_ref().is_none_or(|f| f.data.is_empty()) {
        result.fallback = true;
    }
    ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
    ensure!(
        result.matched <= series as u64,
        SelectionLimit::Series(series)
    );
    check()?;
    Ok(result)
}

/// Merge 4+ node partial slot folds (`min`/`max`/`count`/`group`) after verifying
/// that all replicas of every slot produced identical per-slot SHA-256 input
/// digests and slot costs, and that every slot was evaluated by exactly one node.
pub(super) fn combine_partial(
    plan: &[u8],
    parts: Vec<ScanResult>,
    bytes: usize,
    series: usize,
    check: impl Fn() -> Result<()>,
) -> Result<ScanResult> {
    let mut result = ScanResult::default();
    let mut slot_digests: BTreeMap<Shard, Digest> = BTreeMap::new();
    let mut slot_costs: BTreeMap<Shard, (u64, u64)> = BTreeMap::new();
    let mut evaluated_slots: BTreeSet<Shard> = BTreeSet::new();
    let mut all_slots: BTreeSet<Shard> = BTreeSet::new();
    let mut partials: Vec<Vec<u8>> = Vec::new();
    let mut total_rows = 0u64;

    for mut part in parts {
        check()?;
        let Some(vote) = part.fold.take() else {
            result.fallback = true;
            continue;
        };
        ensure!(
            part.rows.is_empty()
                && part
                    .window_costs
                    .iter()
                    .map(|c| c.0)
                    .eq(part.coverage.iter().map(|t| t.shard))
                && part
                    .window_costs
                    .iter()
                    .try_fold(0u64, |acc, c| acc.checked_add(c.1))
                    == Some(part.matched)
                && part
                    .window_costs
                    .iter()
                    .try_fold(0u64, |acc, c| acc.checked_add(c.2))
                    .is_some_and(|sum| part.charge >= sum)
                && vote.rows <= part.matched,
            "invalid partial-window accounting"
        );
        result.fallback |= part.fallback;
        let is_eval = !vote.data.is_empty();
        let mut part_slots: BTreeSet<Shard> = BTreeSet::new();
        for &(slot, matched, cost_bytes) in &part.window_costs {
            if !part_slots.insert(slot) {
                result.fallback = true;
            }
            all_slots.insert(slot);
            if let Some(&prev) = slot_costs.get(&slot) {
                if prev != (matched, cost_bytes) {
                    result.fallback = true;
                }
            } else {
                slot_costs.insert(slot, (matched, cost_bytes));
            }
            if is_eval && !evaluated_slots.insert(slot) {
                // Duplicate evaluation of the same slot would double-count `count`!
                result.fallback = true;
            }
        }
        let mut proof_slots: BTreeSet<Shard> = BTreeSet::new();
        for (slot, digest) in part.proofs {
            if !proof_slots.insert(slot) {
                result.fallback = true;
            }
            if let Some(&prev) = slot_digests.get(&slot) {
                if prev != digest {
                    result.fallback = true;
                }
            } else {
                slot_digests.insert(slot, digest);
            }
        }
        if proof_slots != part_slots {
            result.fallback = true;
        }
        if is_eval {
            total_rows = total_rows.saturating_add(vote.rows);
            partials.push(vote.data);
        }
        result.coverage.append(&mut part.coverage);
    }
    if evaluated_slots != all_slots || all_slots.is_empty() {
        result.fallback = true;
    }
    result.matched = slot_costs
        .values()
        .map(|c| c.0)
        .fold(0u64, u64::saturating_add);
    result.charge = slot_costs
        .values()
        .map(|c| c.1)
        .fold(0u64, u64::saturating_add);
    ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
    ensure!(
        result.matched <= series as u64,
        SelectionLimit::Series(series)
    );
    if !result.fallback {
        // Enforce the global PromQL 50M intermediate sample budget across all
        // evaluators before accepting the combined partial-fold payload.
        if crate::query::check_window_sample_budget(plan, result.matched, result.charge).is_err() {
            result.fallback = true;
        } else {
            match crate::query::combine_partial(plan, &partials, bytes, &check) {
                Ok(data) => {
                    result.fold = Some(Box::new(Fold {
                        digest: [0u8; 32],
                        rows: total_rows,
                        data,
                    }));
                }
                Err(_) => {
                    check()?;
                    result.fallback = true;
                }
            }
        }
    }
    check()?;
    Ok(result)
}
