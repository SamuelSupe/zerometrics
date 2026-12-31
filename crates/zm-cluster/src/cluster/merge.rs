//! Replica identity is the full binary label set. Resolve timestamp
//! collisions before constructing a Prometheus iterator or folding a window.
mod collectors;
mod fold;
use super::wire::{Order, Row, Scan, ScanResult, Source};
use crate::{
    model::Point,
    storage::{Columns, Contribution, SelectionLimit},
};
use anyhow::{Context, Result, ensure};
use std::collections::{BTreeMap, BTreeSet};

pub use crate::history::{history, points};

fn raw(mut inputs: Vec<Source>) -> Result<Option<Row>> {
    let order = inputs.iter().map(|s| s.order).min().unwrap();
    let identical = inputs.iter().skip(1).all(|other| {
        let a = &inputs[0];
        a.count == other.count
            && a.floor == other.floor
            && a.prefix == other.prefix
            && crate::kernel::distributed::same_points(&a.points, &other.points)
            && crate::kernel::key_equal(&a.packed, &other.packed)
    });
    if identical {
        inputs.truncate(1);
    }
    let key = std::mem::take(&mut inputs[0].key);
    if inputs.len() == 1 && inputs[0].count != 0 {
        let one = inputs.pop().unwrap();
        return Ok(Some(Row {
            key,
            order,
            body: one.packed,
            column_points: one.count,
        }));
    }
    let floor = inputs.iter().map(|s| s.floor).max().unwrap();
    let mut anchors = vec![];
    let mut samples = vec![];
    let mut scratch = vec![];
    if inputs.len() >= 2 && inputs.iter().all(|s| s.count != 0 && s.prefix.is_none()) {
        let mut columns = Vec::with_capacity(inputs.len());
        for s in &inputs {
            let mut column = Vec::new();
            Columns::unpack(&s.packed, s.count as usize, &mut scratch, |pairs| {
                column.extend_from_slice(pairs)
            })?;
            columns.push(column);
        }
        if let Some(data) = crate::kernel::replicas::merge(&columns) {
            let selected = &data[data.partition_point(|p| (p[0] as i64) < floor)..];
            if selected.is_empty() {
                return Ok(None);
            }
            let mut body = Vec::with_capacity(8 + 16 * selected.len());
            crate::query::pairs_body(&mut body, selected);
            return Ok(Some(Row {
                key,
                order,
                body,
                column_points: 0,
            }));
        }
        // All-different votes and misaligned conflicts need every source.
        samples.extend(columns.into_iter().flatten().map(|[ts, bits]| Point {
            ts: ts as i64,
            bits,
            detail: Box::default(),
        }));
        inputs.clear();
    }
    for source in inputs {
        if let Some(p) = source.prefix {
            anchors.push(p);
        }
        if source.count != 0 {
            Columns::unpack(
                &source.packed,
                source.count as usize,
                &mut scratch,
                |pairs| {
                    samples.extend(pairs.iter().map(|&[ts, bits]| Point {
                        ts: ts as i64,
                        bits,
                        detail: Box::default(),
                    }));
                },
            )?;
        } else {
            samples.extend(source.points);
        }
    }
    let (mut data, mut prior) = history(samples, anchors)?;
    if data.is_empty() {
        return Ok(None);
    }
    if data[0].as_ref().is_delta() {
        if let Some(anchor) = prior.take() {
            ensure!(anchor.as_ref().is_delta(), "invalid Delta prefix");
            data.insert(0, anchor);
        }
        crate::delta::accumulate(&mut data)?;
    }
    let first = data.partition_point(|p| p.ts < floor);
    let selected = &data[first..];
    if selected.is_empty() {
        return Ok(None);
    }
    if first != 0 && prior.as_ref().is_none_or(|v| v.ts < data[first - 1].ts) {
        prior = Some(data[first - 1].clone());
    }
    let mut body = vec![];
    crate::query::row_body(&mut body, selected, prior.as_ref());
    Ok(Some(Row {
        order,
        key,
        body,
        column_points: 0,
    }))
}

pub(super) fn combine(
    parts: Vec<ScanResult>,
    spec: &Scan,
    bytes: usize,
    series: usize,
    ha: Option<&crate::tenant::Ha>,
    check: impl Fn() -> Result<()>,
) -> Result<ScanResult> {
    if let Scan::Window { plan, .. } = spec
        && parts.iter().any(|p| p.fold.is_some())
    {
        if parts.iter().any(|p| !p.proofs.is_empty()) {
            return fold::combine_partial(plan, parts, bytes, series, check);
        }
        return fold::combine(parts, bytes, series, check);
    }
    let mut result = ScanResult::default();
    let mut inputs = BTreeMap::<Vec<u8>, Vec<Source>>::new();
    let mut labels = BTreeMap::new();
    let mut windows = BTreeMap::<Vec<u8>, Vec<Point>>::new();
    let mut contributions = BTreeMap::<(Vec<u8>, i64, Vec<u8>), (Order, Contribution)>::new();
    let mut pushed = BTreeMap::new();
    let mut costs = BTreeMap::<u32, (u64, u64)>::new();
    let mut coverage = BTreeMap::<u32, usize>::new();
    let mut derived = BTreeSet::new();
    let mut archives = BTreeMap::<u32, BTreeMap<String, Vec<u8>>>::new();
    for mut part in parts {
        check()?;
        for t in &part.coverage {
            *coverage.entry(t.shard).or_default() += 1;
        }
        if matches!(spec, Scan::Archive | Scan::Usage) {
            ensure!(
                part.archives.len() == part.coverage.len(),
                "missing slot statistics"
            );
            for (t, archive) in part.coverage.iter().zip(part.archives) {
                ensure!(
                    archives
                        .entry(t.shard)
                        .or_default()
                        .insert(part.storage.clone(), archive)
                        .is_none(),
                    "duplicate storage statistics"
                );
            }
        }
        result.coverage.append(&mut part.coverage);
        result.fallback |= part.fallback;
        derived.extend(part.derived);
        if matches!(spec, Scan::Window { .. }) {
            ensure!(
                part.rows.len() == part.proofs.len(),
                "missing window input proof"
            );
            for (slot, matched, bytes) in part.window_costs {
                let cost = costs.entry(slot).or_default();
                cost.0 = cost.0.max(matched);
                cost.1 = cost.1.max(bytes);
            }
            for (mut row, (s, digest)) in part.rows.into_iter().zip(part.proofs) {
                // The map owns the original label bytes until the vote ends.
                // Keep a single body even when all owners return a dense row.
                match pushed.entry(std::mem::take(&mut row.key)) {
                    std::collections::btree_map::Entry::Vacant(e) => {
                        e.insert((row, s, digest, 1usize));
                    }
                    std::collections::btree_map::Entry::Occupied(mut e) => {
                        let (prior, slot, hash, n) = e.get_mut();
                        if s != *slot || *hash != digest {
                            result.fallback = true;
                        }
                        if prior.body.is_empty() {
                            prior.body = row.body;
                        } else if !row.body.is_empty() && row.body != prior.body {
                            result.fallback = true;
                        }
                        prior.order = prior.order.min(row.order);
                        *n += 1;
                    }
                }
            }
        } else {
            for row in part.rows {
                labels.entry(row.key.clone()).or_insert(row);
            }
        }
        for mut src in part.sources {
            let key = std::mem::take(&mut src.key);
            inputs.entry(key).or_default().push(src);
        }
        for (k, v) in part.windows {
            windows.entry(k).or_default().extend(v);
        }
        for (order, mut contribution) in part.partials {
            let identity = (
                contribution.key.clone(),
                contribution.end,
                std::mem::take(&mut contribution.source_key),
            );
            contribution.source = 0;
            match contributions.entry(identity) {
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert((order, contribution));
                }
                std::collections::btree_map::Entry::Occupied(mut e) => {
                    let (first, prior) = e.get_mut();
                    *first = (*first).min(order);
                    // A different summary can represent a missing subset.
                    // It is unsafe to add it to the other replica's summary.
                    ensure!(
                        prior.same_window(&contribution)?,
                        "replica rollup differs, repair required"
                    );
                }
            }
        }
    }
    if matches!(spec, Scan::Window { .. }) {
        for (key, (mut row, s, _, n)) in pushed {
            // A slow or failed owner may have been the only evaluator.
            // Re-read the pinned vector as raw data in that case.
            if row.body.is_empty() || coverage.get(&s) != Some(&n) {
                result.fallback = true;
            }
            row.key = key;
            result.rows.push(row);
        }
        if !result.fallback {
            ensure!(coverage.keys().eq(costs.keys()), "missing window cost");
        }
        result.matched = costs
            .values()
            .map(|c| c.0)
            .sum::<u64>()
            .max(result.rows.len() as u64);
        result.charge = costs.values().map(|c| c.1).sum();
        result.charge = result.charge.max(
            result
                .rows
                .iter()
                .map(|r| (r.body.len() + r.key.len() + 12) as u64)
                .sum(),
        );
    } else {
        let inputs = if let Some(ha) = ha {
            collectors::project(inputs, ha, &check)?
        } else {
            inputs
        };
        result.matched = (labels.len() + inputs.len() + windows.len()) as u64;
        result.rows = labels.into_values().collect();
        for (i, (key, mut rows)) in inputs.into_iter().enumerate() {
            if i % 256 == 0 {
                check()?;
            }
            rows.first_mut().context("empty source set")?.key = key;
            if let Some(row) = raw(rows)? {
                result.rows.push(row);
            }
        }
        for (key, mut v) in windows {
            // A scalar summary carries no event identities. A majority or
            // the largest sum can still omit different acknowledged events.
            v.sort_unstable_by_key(|p| p.ts);
            v.dedup();
            ensure!(
                v.windows(2).all(|p| p[0].ts != p[1].ts),
                "replica rollup differs, repair required"
            );
            result.windows.push((key, v));
        }
        let unique = contributions
            .keys()
            .map(|(_, _, key)| key)
            .collect::<BTreeSet<_>>();
        result.matched += unique.len() as u64;
        result.partials = contributions.into_values().collect();
        crate::query::distributed::finish_rollups(&mut result)?;
        // Logical counts remain one row per slot. Object ownership, cache
        // state and local disk usage belong to each physical volume.
        let mut encoded = 0usize;
        for (slot, copies) in archives {
            check()?;
            let mut replicas = Vec::with_capacity(copies.len());
            for (node, row) in copies {
                let mut item: serde_json::Value = serde_json::from_slice(&row)?;
                ensure!(item.is_object(), "invalid slot statistics");
                item["node"] = node.into();
                item["shard"] = slot.into();
                replicas.push(item);
            }
            let mut logical = replicas.first().context("empty statistics")?.clone();
            logical["replicaCount"] = replicas.len().into();
            logical["replicas"] = replicas.into();
            let row = serde_json::to_vec(&logical)?;
            encoded = encoded.saturating_add(row.len());
            ensure!(encoded <= bytes, SelectionLimit::Memory);
            result.archives.push(row);
        }
        result.derived = derived.into_iter().collect();
        result.charge = result
            .rows
            .iter()
            .map(|r| {
                4 + r.key.len() as u64
                    + if r.column_points > 0 {
                        8 + 16 * u64::from(r.column_points)
                    } else {
                        r.body.len() as u64
                    }
            })
            .sum::<u64>()
            + result.archives.iter().map(|v| v.len() as u64).sum::<u64>();
    }
    ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
    ensure!(
        result.matched <= series as u64,
        SelectionLimit::Series(series)
    );
    result
        .rows
        .sort_unstable_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
    check()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::wire::{Id, Ticket, WINDOW_VERSION};
    use crate::tenant::auth::{Action, Grant};

    fn window(source: u64, proof: u8, body: &[u8]) -> ScanResult {
        let ticket = Ticket {
            grant: Grant {
                ingress: 1,
                actor: [0; 32],
                delegate: None,
                tenant: "101".parse().unwrap(),
                auth_epoch: 1,
                policy_version: 1,
                dictionary: 1,
                request: [0; 16],
                until: 1,
                action: Action::Read,
            },
            shard: 0,
            epoch: 1,
            policy: 1,
            applied: 1,
            id: Id(1, source),
        };
        ScanResult {
            coverage: vec![ticket],
            rows: vec![Row {
                key: b"metric".to_vec(),
                body: body.to_vec(),
                order: Order {
                    received: source as i64,
                    ..Default::default()
                },
                ..Default::default()
            }],
            proofs: vec![(0, [proof; 32])],
            window_costs: vec![(0, 1, 128)],
            ..Default::default()
        }
    }

    #[test]
    fn folded_window_needs_a_complete_vote_from_each_participant() {
        let spec = Scan::Window {
            version: WINDOW_VERSION,
            plan: Vec::new(),
        };
        let merge = |parts| combine(parts, &spec, 128, 1, None, || Ok(())).unwrap();
        let vote = |owner: u64, digest: u8, compute: bool| {
            let mut p = window(owner, digest, &[]);
            p.proofs.clear();
            p.rows.clear();
            p.charge = 128;
            p.matched = 1;
            p.fold = Some(Box::new(crate::cluster::wire::Fold {
                digest: [digest; 32],
                rows: 1,
                data: if compute { vec![0; 4] } else { vec![] },
            }));
            p
        };
        let ok = merge(vec![vote(1, 7, false), vote(2, 7, true), vote(3, 7, false)]);
        assert!(!ok.fallback);
        assert_eq!(ok.fold.unwrap().data, vec![0; 4]);
        assert_eq!((ok.charge, ok.matched), (128, 1));
        assert!(merge(vec![vote(1, 7, true), vote(2, 8, false)]).fallback);
        assert!(merge(vec![vote(1, 7, false), vote(2, 7, false)]).fallback);
        assert!(merge(vec![vote(1, 7, true), window(2, 7, &[])]).fallback);
        let mut different = vote(3, 7, false);
        different.window_costs[0].2 -= 1;
        assert!(merge(vec![vote(1, 7, true), different]).fallback);
    }

    #[test]
    fn window_requires_equal_inputs_and_an_evaluator_on_the_serving_vector() {
        let spec = Scan::Window {
            version: WINDOW_VERSION,
            plan: Vec::new(),
        };
        let merge = |parts| combine(parts, &spec, 128, 1, None, || Ok(())).unwrap();
        let body = [1, 0, 0, 0, 0, 0, 0, 0, 0];
        let ok = merge(vec![
            window(1, 7, &[]),
            window(2, 7, &body),
            window(3, 7, &[]),
        ]);
        assert!(!ok.fallback);
        assert_eq!(ok.rows[0].body, body);
        assert_eq!(ok.rows[0].order.received, 1);
        assert_eq!((ok.matched, ok.charge), (1, 128));
        assert!(merge(vec![window(1, 7, &[]), window(2, 7, &[])]).fallback);
        assert!(merge(vec![window(1, 7, &body), window(2, 8, &[])]).fallback);
        assert!(merge(vec![window(1, 7, &body), window(2, 7, &[0])]).fallback);
        let mut absent = window(2, 7, &[]);
        absent.rows.clear();
        absent.proofs.clear();
        assert!(merge(vec![window(1, 7, &body), absent]).fallback);
    }
}
