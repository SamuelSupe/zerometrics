//! Distributed replica merge with HA projection, whole/partial window fold verification,
//! `result.derived` accounting (Bug #10), and `hashbrown` + Rayon raw merge (Cliff #6).
use super::config::Shard;
use super::wire::{Digest, Fold, Order, Row, Scan, ScanResult, Source};
use crate::model::Point;
use crate::storage::{Columns, Contribution, SelectionLimit};
use crate::tenant::Ha;
use anyhow::{Context, Result, ensure};
use hashbrown::{HashMap, hash_map::Entry as HEntry};
use rayon::prelude::*;
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry as BEntry};

pub use crate::history::{history, points};

fn pt([ts, bits]: [u64; 2]) -> Point {
    Point {
        ts: ts as i64,
        bits,
        detail: Box::default(),
    }
}
fn unpack_into(s: &Source, scratch: &mut Vec<[u64; 2]>, out: &mut Vec<Point>) -> Result<()> {
    Columns::unpack(&s.packed, s.count as usize, scratch, |p| {
        out.extend(p.iter().copied().map(pt));
    })
}
fn sat_sum(it: impl Iterator<Item = u64>) -> u64 {
    it.fold(0u64, u64::saturating_add)
}

fn project_ha(
    inputs: HashMap<Vec<u8>, Vec<Source>>,
    ha: &Ha,
    check: &impl Fn() -> Result<()>,
) -> Result<HashMap<Vec<u8>, Vec<Source>>> {
    struct Logical(Order, i64, Vec<Point>, Vec<(String, Vec<Point>)>);
    let mut groups = HashMap::<Vec<u8>, Logical>::new();
    let mut scratch = vec![];
    for (key, sources) in inputs {
        check()?;
        let f = sources.first().context("empty replica set")?;
        let lkey = ha.logical(&key).into_owned();
        let g = groups
            .entry(lkey)
            .or_insert_with(|| Logical(f.order, f.floor, vec![], vec![]));
        let (mut data, mut prefixes) = (vec![], vec![]);
        for mut s in sources {
            (g.0, g.1) = (g.0.min(s.order), g.1.max(s.floor));
            if let Some(p) = s.prefix.take() {
                prefixes.push(p);
            }
            if s.count != 0 {
                unpack_into(&s, &mut scratch, &mut data)?;
            } else {
                data.extend(s.points);
            }
        }
        let (data, pfx) = history(data, prefixes)?;
        if let Some(p) = pfx {
            g.2.push(p);
        }
        g.3.push((ha.source(&key).unwrap_or("").to_owned(), data));
    }
    groups
        .into_iter()
        .map(|(key, g)| {
            check()?;
            let (points, prefix) = history(ha.resolve(g.3), g.2)?;
            let src = Source {
                order: g.0,
                floor: g.1,
                points,
                prefix,
                key: vec![],
                packed: vec![],
                count: 0,
            };
            Ok((key, vec![src]))
        })
        .collect()
}

fn combine_fold(
    plan: &[u8],
    parts: Vec<ScanResult>,
    bytes: usize,
    series: usize,
    check: impl Fn() -> Result<()>,
) -> Result<ScanResult> {
    let partial = parts.iter().any(|p| !p.proofs.is_empty());
    let mut res = ScanResult::default();
    let mut digs = BTreeMap::<Shard, Digest>::new();
    let mut costs = BTreeMap::<Shard, (u64, u64)>::new();
    let (mut evals, mut all) = (BTreeSet::new(), BTreeSet::new());
    let (mut partials, mut total_rows) = (vec![], 0u64);
    for mut part in parts {
        check()?;
        let Some(vote) = part.fold.take() else {
            res.fallback = true;
            continue;
        };
        let wc = &part.window_costs;
        let msum = wc.iter().try_fold(0u64, |a, c| a.checked_add(c.1));
        let bsum = wc.iter().try_fold(0u64, |a, c| a.checked_add(c.2));
        let ok = part.rows.is_empty()
            && (partial || part.proofs.is_empty())
            && wc
                .iter()
                .map(|c| c.0)
                .eq(part.coverage.iter().map(|t| t.shard))
            && msum == Some(part.matched)
            && bsum.is_some_and(|s| part.charge >= s)
            && vote.rows <= part.matched;
        ensure!(ok, "invalid folded-window accounting");
        res.fallback |= part.fallback;
        res.coverage.append(&mut part.coverage);
        if partial {
            let is_eval = !vote.data.is_empty();
            let (mut ps, mut pr) = (BTreeSet::new(), BTreeSet::new());
            for &(s, m, b) in &part.window_costs {
                let clash = *costs.entry(s).or_insert((m, b)) != (m, b);
                res.fallback |= !ps.insert(s) || clash || (is_eval && !evals.insert(s));
                all.insert(s);
            }
            for (s, d) in part.proofs {
                res.fallback |= !pr.insert(s) || *digs.entry(s).or_insert(d) != d;
            }
            res.fallback |= pr != ps;
            if is_eval {
                total_rows = total_rows.saturating_add(vote.rows);
                partials.push(vote.data);
            }
        } else {
            res.charge = res.charge.max(part.charge);
            res.matched = res.matched.max(part.matched);
            if let Some(prior) = &mut res.fold {
                res.fallback |= prior.digest != vote.digest
                    || prior.rows != vote.rows
                    || res.window_costs != part.window_costs;
                if prior.data.is_empty() {
                    prior.data = vote.data;
                } else if !vote.data.is_empty() && prior.data != vote.data {
                    res.fallback = true;
                }
            } else {
                (res.window_costs, res.fold) = (part.window_costs, Some(vote));
            }
        }
    }
    if partial {
        res.fallback |= evals != all || all.is_empty();
        res.matched = sat_sum(costs.values().map(|c| c.0));
        res.charge = sat_sum(costs.values().map(|c| c.1));
    } else if res.fold.as_ref().is_none_or(|f| f.data.is_empty()) {
        res.fallback = true;
    }
    ensure!(res.charge <= bytes as u64, SelectionLimit::Memory);
    ensure!(res.matched <= series as u64, SelectionLimit::Series(series));
    if partial && !res.fallback {
        let ok = crate::query::check_window_sample_budget(plan, res.matched, res.charge).is_ok();
        if !ok {
            res.fallback = true;
        } else if let Ok(data) = crate::query::combine_partial(plan, &partials, bytes, &check) {
            res.fold = Some(Box::new(Fold {
                digest: [0; 32],
                rows: total_rows,
                data,
            }));
        } else {
            check()?;
            res.fallback = true;
        }
    }
    check()?;
    Ok(res)
}

fn raw(mut inputs: Vec<Source>) -> Result<Option<Row>> {
    let order = inputs
        .iter()
        .map(|s| s.order)
        .min()
        .context("empty source set")?;
    let a = &inputs[0];
    let same = inputs.iter().skip(1).all(|o| {
        a.count == o.count
            && a.floor == o.floor
            && a.prefix == o.prefix
            && crate::kernel::distributed::same_points(&a.points, &o.points)
            && crate::kernel::key_equal(&a.packed, &o.packed)
    });
    if same {
        inputs.truncate(1);
    }
    let key = std::mem::take(&mut inputs[0].key);
    if inputs.len() == 1 && inputs[0].count != 0 {
        let one = inputs.pop().context("empty source set")?;
        return Ok(Some(Row {
            key,
            order,
            body: one.packed,
            column_points: one.count,
        }));
    }
    let floor = inputs
        .iter()
        .map(|s| s.floor)
        .max()
        .context("empty source set")?;
    let (mut anchors, mut samples, mut scratch) = (vec![], vec![], vec![]);
    if inputs.len() >= 2 && inputs.iter().all(|s| s.count != 0 && s.prefix.is_none()) {
        let mut cols = Vec::with_capacity(inputs.len());
        for s in &inputs {
            let mut col = vec![];
            Columns::unpack(&s.packed, s.count as usize, &mut scratch, |p| {
                col.extend_from_slice(p)
            })?;
            cols.push(col);
        }
        if let Some(data) = crate::kernel::replicas::merge(&cols) {
            let sel = &data[data.partition_point(|p| (p[0] as i64) < floor)..];
            if sel.is_empty() {
                return Ok(None);
            }
            let mut body = Vec::with_capacity(8 + 16 * sel.len());
            crate::query::pairs_body(&mut body, sel);
            return Ok(Some(Row {
                key,
                order,
                body,
                column_points: 0,
            }));
        }
        samples.extend(cols.into_iter().flatten().map(pt));
        inputs.clear();
    }
    for mut s in inputs {
        if let Some(p) = s.prefix.take() {
            anchors.push(p);
        }
        if s.count != 0 {
            unpack_into(&s, &mut scratch, &mut samples)?;
        } else {
            samples.extend(s.points);
        }
    }
    let (mut data, mut prior) = history(samples, anchors)?;
    if data.is_empty() {
        return Ok(None);
    }
    if data[0].as_ref().is_delta() {
        if let Some(a) = prior.take() {
            ensure!(a.as_ref().is_delta(), "invalid Delta prefix");
            data.insert(0, a);
        }
        crate::delta::accumulate(&mut data)?;
    }
    let first = data.partition_point(|p| p.ts < floor);
    let sel = &data[first..];
    if sel.is_empty() {
        return Ok(None);
    }
    if first != 0 && prior.as_ref().is_none_or(|v| v.ts < data[first - 1].ts) {
        prior = Some(data[first - 1].clone());
    }
    let mut body = vec![];
    crate::query::row_body(&mut body, sel, prior.as_ref());
    Ok(Some(Row {
        order,
        key,
        body,
        column_points: 0,
    }))
}

fn finish_archives(
    archives: BTreeMap<u32, BTreeMap<String, Vec<u8>>>,
    bytes: usize,
    check: &impl Fn() -> Result<()>,
) -> Result<Vec<Vec<u8>>> {
    let (mut out, mut encoded) = (Vec::with_capacity(archives.len()), 0usize);
    for (slot, copies) in archives {
        check()?;
        let mut reps = Vec::with_capacity(copies.len());
        for (node, row) in copies {
            let mut item: serde_json::Value = serde_json::from_slice(&row)?;
            ensure!(item.is_object(), "invalid slot statistics");
            (item["node"], item["shard"]) = (node.into(), slot.into());
            reps.push(item);
        }
        let mut logical = reps.first().context("empty statistics")?.clone();
        (logical["replicaCount"], logical["replicas"]) = (reps.len().into(), reps.into());
        let row = serde_json::to_vec(&logical)?;
        encoded = encoded.saturating_add(row.len());
        ensure!(encoded <= bytes, SelectionLimit::Memory);
        out.push(row);
    }
    Ok(out)
}

pub(crate) fn combine(
    parts: Vec<ScanResult>,
    spec: &Scan,
    bytes: usize,
    series: usize,
    ha: Option<&Ha>,
    check: impl Fn() -> Result<()>,
) -> Result<ScanResult> {
    if let Scan::Window { plan, .. } = spec
        && parts.iter().any(|p| p.fold.is_some())
    {
        return combine_fold(plan, parts, bytes, series, check);
    }
    let mut res = ScanResult::default();
    let mut inputs = HashMap::<Vec<u8>, Vec<Source>>::new();
    let mut labels = HashMap::<Vec<u8>, Row>::new();
    let mut windows = BTreeMap::<Vec<u8>, Vec<Point>>::new();
    let mut contribs = BTreeMap::<(Vec<u8>, i64, Vec<u8>), (Order, Contribution)>::new();
    let mut pushed = HashMap::<Vec<u8>, (Row, u32, Digest, usize)>::new();
    let mut costs = BTreeMap::<u32, (u64, u64)>::new();
    let mut cov = BTreeMap::<u32, usize>::new();
    let (mut derived, mut derived_bytes) = (BTreeSet::new(), 0u64);
    let mut archives = BTreeMap::<u32, BTreeMap<String, Vec<u8>>>::new();

    for mut part in parts {
        check()?;
        for t in &part.coverage {
            *cov.entry(t.shard).or_default() += 1;
        }
        if matches!(spec, Scan::Archive | Scan::Usage) {
            ensure!(
                part.archives.len() == part.coverage.len(),
                "missing slot stats"
            );
            for (t, a) in part.coverage.iter().zip(part.archives) {
                let m = archives.entry(t.shard).or_default();
                ensure!(
                    m.insert(part.storage.clone(), a).is_none(),
                    "dup storage stats"
                );
            }
        }
        res.coverage.append(&mut part.coverage);
        res.fallback |= part.fallback;
        for d in part.derived {
            let cost = (d.len() + 4) as u64;
            if derived.insert(d) {
                derived_bytes = derived_bytes.saturating_add(cost);
                ensure!(derived_bytes <= bytes as u64, SelectionLimit::Memory);
            }
        }
        if matches!(spec, Scan::Window { .. }) {
            ensure!(part.rows.len() == part.proofs.len(), "missing window proof");
            for (slot, m, b) in part.window_costs {
                let c = costs.entry(slot).or_default();
                *c = (c.0.max(m), c.1.max(b));
            }
            for (mut row, (s, dig)) in part.rows.into_iter().zip(part.proofs) {
                match pushed.entry(std::mem::take(&mut row.key)) {
                    HEntry::Vacant(e) => {
                        e.insert((row, s, dig, 1));
                    }
                    HEntry::Occupied(mut e) => {
                        let (prior, slot, hash, n) = e.get_mut();
                        res.fallback |= s != *slot || *hash != dig;
                        if prior.body.is_empty() {
                            prior.body = row.body;
                        } else if !row.body.is_empty() && row.body != prior.body {
                            res.fallback = true;
                        }
                        (prior.order, *n) = (prior.order.min(row.order), *n + 1);
                    }
                }
            }
        } else {
            for mut r in part.rows {
                labels.entry(std::mem::take(&mut r.key)).or_insert(r);
            }
        }
        for mut s in part.sources {
            inputs
                .entry(std::mem::take(&mut s.key))
                .or_default()
                .push(s);
        }
        for (k, v) in part.windows {
            windows.entry(k).or_default().extend(v);
        }
        for (ord, mut c) in part.partials {
            let id = (c.key.clone(), c.end, std::mem::take(&mut c.source_key));
            c.source = 0;
            match contribs.entry(id) {
                BEntry::Vacant(e) => {
                    e.insert((ord, c));
                }
                BEntry::Occupied(mut e) => {
                    let (first, prior) = e.get_mut();
                    *first = (*first).min(ord);
                    ensure!(prior.same_window(&c)?, "replica rollup differs");
                }
            }
        }
    }

    if matches!(spec, Scan::Window { .. }) {
        for (key, (mut row, s, _, n)) in pushed {
            res.fallback |= row.body.is_empty() || cov.get(&s) != Some(&n);
            row.key = key;
            res.rows.push(row);
        }
        ensure!(
            res.fallback || cov.keys().eq(costs.keys()),
            "missing window cost"
        );
        res.matched = sat_sum(costs.values().map(|c| c.0)).max(res.rows.len() as u64);
        let row_b = sat_sum(
            res.rows
                .iter()
                .map(|r| (r.body.len() + r.key.len() + 12) as u64),
        );
        res.charge = sat_sum(costs.values().map(|c| c.1)).max(row_b);
    } else {
        let inputs = match ha {
            Some(ha) => project_ha(inputs, ha, &check)?,
            None => inputs,
        };
        res.matched = (labels.len() + inputs.len() + windows.len()) as u64;
        if matches!(spec, Scan::Labels { .. }) {
            res.matched = res.matched.saturating_add(derived.len() as u64);
        }
        res.rows = labels
            .into_iter()
            .map(|(k, mut r)| {
                r.key = k;
                r
            })
            .collect();
        if !inputs.is_empty() {
            check()?;
            let prep: Vec<_> = inputs
                .into_iter()
                .map(|(k, mut rs)| {
                    rs.first_mut().context("empty source set")?.key = k;
                    Ok(rs)
                })
                .collect::<Result<_>>()?;
            let rows = if prep.len() >= 64 {
                prep.into_par_iter().map(raw).collect::<Result<Vec<_>>>()?
            } else {
                prep.into_iter().map(raw).collect::<Result<Vec<_>>>()?
            };
            res.rows.extend(rows.into_iter().flatten());
        }
        for (k, mut v) in windows {
            v.sort_unstable_by_key(|p| p.ts);
            v.dedup();
            ensure!(
                v.windows(2).all(|p| p[0].ts != p[1].ts),
                "replica rollup differs"
            );
            res.windows.push((k, v));
        }
        res.matched += contribs
            .keys()
            .map(|(_, _, k)| k)
            .collect::<BTreeSet<_>>()
            .len() as u64;
        res.partials = contribs.into_values().collect();
        crate::query::distributed::finish_rollups(&mut res)?;
        res.archives = finish_archives(archives, bytes, &check)?;
        res.derived = derived.into_iter().collect();
        let row_b = sat_sum(res.rows.iter().map(|r| {
            let b = if r.column_points > 0 {
                8 + 16 * u64::from(r.column_points)
            } else {
                r.body.len() as u64
            };
            4u64.saturating_add(r.key.len() as u64).saturating_add(b)
        }));
        let arc_b = sat_sum(res.archives.iter().map(|v| v.len() as u64));
        res.charge = row_b.saturating_add(arc_b).saturating_add(derived_bytes);
    }
    ensure!(res.charge <= bytes as u64, SelectionLimit::Memory);
    ensure!(res.matched <= series as u64, SelectionLimit::Series(series));
    res.rows
        .sort_unstable_by(|a, b| a.order.cmp(&b.order).then_with(|| a.key.cmp(&b.key)));
    check()?;
    Ok(res)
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
            p.fold = Some(Box::new(Fold {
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

    fn partial_ticket(shard: u32, source: u64) -> Ticket {
        Ticket {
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
            shard,
            epoch: 1,
            policy: 1,
            applied: 1,
            id: Id(shard as u64 + 1, source),
        }
    }

    fn bridge_one(key: &[u8], ts: u64, val: f64) -> Vec<u8> {
        let mut out = 1u32.to_le_bytes().to_vec();
        out.extend_from_slice(&(key.len() as u32).to_le_bytes());
        out.extend_from_slice(key);
        crate::query::pairs_body(&mut out, &[[ts, val.to_bits()]]);
        out
    }

    #[test]
    fn partial_fold_merges_disjoint_slots_and_detects_faults_and_cancellation() {
        let mut key = Vec::new();
        crate::model::encode_key(&mut [(crate::model::NAME, "m"), ("job", "a")], &mut key).unwrap();
        let plan = serde_json::to_vec(&serde_json::json!({
            "Matchers": [], "Function": "selector", "Aggregate": "count", "Grouping": ["job"],
            "Without": false, "Start": 1000, "End": 1000, "Step": 0, "Window": 300_000, "MaxSamples": 50_000_000
        })).unwrap();
        let spec = Scan::Window {
            version: WINDOW_VERSION,
            plan,
        };
        let make_part = |node: u64, slots: &[(u32, u8, u64, u64)], data: Vec<u8>| ScanResult {
            coverage: slots
                .iter()
                .map(|&(s, _, _, _)| partial_ticket(s, node))
                .collect(),
            proofs: slots.iter().map(|&(s, d, _, _)| (s, [d; 32])).collect(),
            window_costs: slots.iter().map(|&(s, _, m, b)| (s, m, b)).collect(),
            matched: slots.iter().map(|&(_, _, m, _)| m).sum(),
            charge: slots.iter().map(|&(_, _, _, b)| b).sum(),
            fold: Some(Box::new(Fold {
                digest: [0; 32],
                rows: slots.len() as u64,
                data,
            })),
            ..Default::default()
        };
        let n1_eval = || make_part(1, &[(0, 11, 2, 128)], bridge_one(&key, 1000, 2.0));
        let n1_vote = || make_part(1, &[(1, 22, 3, 256)], Vec::new());
        let n2_eval = || make_part(2, &[(1, 22, 3, 256)], bridge_one(&key, 1000, 3.0));
        let n2_vote = || make_part(2, &[(0, 11, 2, 128)], Vec::new());
        let ok = combine(
            vec![n1_eval(), n1_vote(), n2_eval(), n2_vote()],
            &spec,
            1 << 20,
            100,
            None,
            || Ok(()),
        )
        .unwrap();
        assert!(!ok.fallback);
        assert_eq!((ok.matched, ok.charge), (5, 384));
        let fold = ok.fold.unwrap();
        assert_eq!(fold.rows, 2);
        assert_eq!(
            crate::query::decode_bridge_series(&fold.data).unwrap()[0].floats[0].val,
            5.0
        );
        assert!(
            combine(
                vec![
                    n1_eval(),
                    make_part(3, &[(0, 11, 2, 128)], bridge_one(&key, 1000, 2.0)),
                    n2_eval()
                ],
                &spec,
                1 << 20,
                100,
                None,
                || Ok(())
            )
            .unwrap()
            .fallback
        );
        assert!(
            combine(
                vec![
                    n1_eval(),
                    n1_vote(),
                    n2_eval(),
                    make_part(2, &[(0, 99, 2, 128)], Vec::new())
                ],
                &spec,
                1 << 20,
                100,
                None,
                || Ok(())
            )
            .unwrap()
            .fallback
        );
        let mut forged = n1_vote();
        forged.coverage = vec![partial_ticket(0, 1), partial_ticket(1, 1)];
        forged.window_costs = vec![(0, 2, 128), (1, 3, 256)];
        forged.matched = 5;
        forged.charge = 384;
        forged.proofs = vec![(0, [11; 32]), (0, [11; 32])];
        assert!(
            combine(
                vec![n1_eval(), n2_eval(), forged],
                &spec,
                1 << 20,
                100,
                None,
                || Ok(())
            )
            .unwrap()
            .fallback
        );
        assert!(
            combine(
                vec![n1_eval(), n1_vote(), n2_vote()],
                &spec,
                1 << 20,
                100,
                None,
                || Ok(())
            )
            .unwrap()
            .fallback
        );
        let huge_a = make_part(1, &[(0, 11, 4_000_000, 128)], bridge_one(&key, 1000, 2.0));
        let huge_b = make_part(2, &[(1, 22, 4_000_000, 128)], bridge_one(&key, 1000, 3.0));
        assert!(
            combine(
                vec![huge_a, huge_b],
                &spec,
                1 << 20,
                10_000_000,
                None,
                || Ok(())
            )
            .unwrap()
            .fallback
        );
        let calls = std::sync::atomic::AtomicUsize::new(0);
        assert!(
            combine(
                vec![n1_eval(), n1_vote(), n2_eval(), n2_vote()],
                &spec,
                1 << 20,
                100,
                None,
                || {
                    if calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 4 {
                        anyhow::bail!("cancelled");
                    }
                    Ok(())
                }
            )
            .is_err()
        );
    }

    #[test]
    fn raw_merge_resolves_conflicts_enforces_floor_and_rejects_divergent_rollups() {
        let mut key = Vec::new();
        crate::model::encode_key(&mut [(crate::model::NAME, "temp")], &mut key).unwrap();
        let spec = Scan::Raw {
            matchers: Vec::new(),
            lo: 0,
            hi: 10_000,
        };
        let src = |order_ms, floor, pts: &[(i64, f64)]| Source {
            key: key.clone(),
            order: Order {
                received: order_ms,
                ..Default::default()
            },
            prefix: None,
            points: pts
                .iter()
                .map(|&(ts, v)| Point {
                    ts,
                    bits: v.to_bits(),
                    detail: Box::default(),
                })
                .collect(),
            floor,
            count: 0,
            packed: Vec::new(),
        };
        let p1 = ScanResult {
            sources: vec![src(10, 0, &[(1000, 1.0), (2000, 2.0)])],
            ..Default::default()
        };
        let p2 = ScanResult {
            sources: vec![src(20, 1500, &[(2000, 2.0), (3000, 3.0)])],
            ..Default::default()
        };
        let merged = combine(vec![p1, p2], &spec, 1 << 20, 10, None, || Ok(())).unwrap();
        assert_eq!(merged.rows.len(), 1);
        assert_eq!(merged.rows[0].order.received, 10);
        let mut wire = 1u32.to_le_bytes().to_vec();
        wire.extend_from_slice(&(merged.rows[0].key.len() as u32).to_le_bytes());
        wire.extend_from_slice(&merged.rows[0].key);
        wire.extend_from_slice(&merged.rows[0].body);
        let ts: Vec<i64> = crate::query::decode_bridge_series(&wire).unwrap()[0]
            .floats
            .iter()
            .map(|p| p.ts)
            .collect();
        assert_eq!(ts, vec![2000, 3000]);
        let w1 = ScanResult {
            windows: vec![(
                key.clone(),
                vec![Point {
                    ts: 60_000,
                    bits: 10.0f64.to_bits(),
                    detail: Box::default(),
                }],
            )],
            ..Default::default()
        };
        let w2 = ScanResult {
            windows: vec![(
                key,
                vec![Point {
                    ts: 60_000,
                    bits: 11.0f64.to_bits(),
                    detail: Box::default(),
                }],
            )],
            ..Default::default()
        };
        assert!(combine(vec![w1, w2], &spec, 1 << 20, 10, None, || Ok(())).is_err());
    }
}
