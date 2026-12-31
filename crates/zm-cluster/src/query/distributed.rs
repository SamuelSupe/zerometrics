//! Scan immutable replica versions using the upstream matcher implementation.
//! The wire format is the same integer/bit representation as the local Go bridge.
use super::{Matcher, Selected, Selector, row_body};
use crate::cluster::{
    machine::Lease,
    wire::{Order, Row, Scan, ScanResult, Source},
};
use crate::storage::SelectionLimit;
use anyhow::{Context as _, Result, ensure};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
};
use tokio::time::Instant;

pub(super) fn select(
    reader: &crate::cluster::select::Reader,
    req: &[u8],
    lo: i64,
    hi: i64,
    remaining: usize,
) -> Result<(Vec<u8>, usize)> {
    let scan = Scan::Raw {
        matchers: req.to_vec(),
        lo,
        hi,
    };
    let data = reader.blocking_scan(
        scan,
        remaining.checked_sub(5).context("query memory limit")?,
    )?;
    let mut output = Vec::with_capacity(data.charge as usize + 5);
    output.push(1);
    output.extend_from_slice(&u32::try_from(data.rows.len())?.to_le_bytes());
    let mut scratch = Vec::new();
    for row in data.rows {
        super::append_key(&mut output, &row.key);
        if row.column_points == 0 {
            output.extend_from_slice(&row.body);
        } else {
            let points = row.column_points as usize;
            ensure!(
                points * 16 + 8 <= remaining.saturating_sub(output.len()),
                SelectionLimit::Memory
            );
            output.extend_from_slice(&row.column_points.to_le_bytes());
            crate::storage::Columns::unpack(&row.body, points, &mut scratch, |pairs| {
                super::pair_values(&mut output, pairs)
            })?;
            output.extend_from_slice(&0u32.to_le_bytes());
        }
    }
    ensure!(
        output.len() <= remaining,
        "query selection exceeds memory budget"
    );
    let logical = output.len().max(data.charge as usize + 5);
    Ok((output, logical))
}

pub fn scan(
    views: &[Arc<Lease>],
    spec: Scan,
    bytes: usize,
    series: usize,
    until: Instant,
    cancelled: &AtomicBool,
    memo: &super::WindowCache,
) -> Result<ScanResult> {
    let mut result = ScanResult::default();
    let check = || {
        ensure!(!cancelled.load(Relaxed), "scan cancelled");
        ensure!(views.iter().all(|v| v.valid()), "tenant lease revoked");
        ensure!(Instant::now() < until, "scan deadline exceeded");
        Ok(())
    };
    let mut seen = BTreeSet::new();
    for v in views {
        ensure!(seen.insert(v.ticket.shard), "overlapping shard ranges");
    }
    match spec {
        Scan::Window { version, plan } => {
            if version != crate::cluster::wire::WINDOW_VERSION
                && version != crate::cluster::wire::WINDOW_INPUTS_VERSION
                && !crate::cluster::wire::window_folded(version)
                && !crate::cluster::wire::window_partial_folded(version)
            {
                return Ok(ScanResult {
                    fallback: true,
                    ..Default::default()
                });
            }
            if let Err(e) = super::batch::push(
                views,
                (&plan, version),
                bytes,
                series,
                &mut result,
                memo,
                check,
            ) {
                if e.is::<crate::storage::floats::Unsupported>() {
                    return Ok(ScanResult {
                        fallback: true,
                        ..Default::default()
                    });
                }
                return Err(e);
            }
        }
        Scan::Raw { matchers, lo, hi } => {
            scan_raw(views, &matchers, lo, hi, bytes, series, &mut result, check)?;
        }
        Scan::Labels { selectors, lo, hi } => {
            scan_labels(views, &selectors, lo, hi, bytes, series, &mut result, check)?;
        }
        Scan::LabelNames { selectors, lo, hi } => {
            scan_label_names(views, &selectors, lo, hi, bytes, series, &mut result, check)?;
        }
        Scan::LabelValues {
            name,
            selectors,
            lo,
            hi,
        } => {
            scan_label_values(
                views,
                &name,
                &selectors,
                lo,
                hi,
                bytes,
                series,
                &mut result,
                check,
            )?;
        }
        Scan::Archive | Scan::Usage => {
            for v in views {
                check()?;
                let status = if matches!(spec, Scan::Archive) {
                    v.snapshot.archive_status()
                } else {
                    v.snapshot.storage_usage()?
                };
                let state = serde_json::to_vec(&status)?;
                result.charge = result.charge.saturating_add(state.len() as u64);
                ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
                result.archives.push(state);
            }
        }
        Scan::Metadata => {
            if let Some(first) = views.first() {
                let metadata = first.snapshot.metadata();
                ensure!(
                    views.iter().all(|v| v.snapshot.metadata() == metadata),
                    "inconsistent metadata"
                );
                result.metadata = (*metadata).clone();
                result.charge = crate::cluster::wire::encode(&result.metadata)?.len() as u64;
            }
        }
    }
    check()?;
    ensure!(
        result.matched <= series as u64,
        SelectionLimit::Series(series)
    );
    ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
    Ok(result)
}

#[allow(clippy::too_many_arguments)]
fn scan_raw(
    views: &[Arc<Lease>],
    matchers: &[u8],
    lo: i64,
    hi: i64,
    bytes: usize,
    series: usize,
    result: &mut ScanResult,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let mut columns = crate::storage::Columns::default();
    let selector = Selector::remote(serde_json::from_slice::<Vec<Matcher>>(matchers)?)?;
    for v in views {
        check()?;
        let s = &v.snapshot;
        let ids = s.try_matching(
            &selector.matchers,
            series.saturating_sub(result.matched as usize),
            |i, val| selector.matches(i, val),
            check,
        )?;
        result.matched = result.matched.saturating_add(ids.len() as u64);
        ensure!(
            result.matched <= series as u64,
            SelectionLimit::Series(series)
        );
        for batch in ids.chunks(1024) {
            check()?;
            let rows = s.replica_rows(
                batch,
                lo,
                hi,
                bytes.saturating_sub(result.charge as usize),
                check,
            )?;
            let keys = s.keys(batch);
            let orders = v.orders.read();
            for ((&id, key), (row, prefix, floor)) in batch.iter().zip(keys).zip(rows) {
                let mut packed = vec![];
                let mut count = 0;
                let mut cost = key.len() + 12 + prefix.as_ref().map_or(0, |p| 16 + p.detail.len());
                let points = match row {
                    Selected::Plain(p) if p.len() >= crate::storage::Columns::MIN_POINTS => {
                        count = u32::try_from(p.len())?;
                        cost += p.len() * 16;
                        columns.pack(&p, &mut packed)?;
                        vec![]
                    }
                    Selected::Plain(p) => p
                        .into_iter()
                        .map(|[ts, bits]| crate::model::Point {
                            ts: ts as i64,
                            bits,
                            detail: Box::default(),
                        })
                        .collect(),
                    Selected::Detailed(p) => p,
                };
                cost += points.iter().map(|p| 16 + p.detail.len()).sum::<usize>();
                result.charge = result.charge.saturating_add(cost as u64);
                ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
                result.sources.push(Source {
                    key,
                    order: orders.get(id as usize).context("missing logical order")?,
                    prefix,
                    points,
                    floor,
                    count,
                    packed,
                });
            }
        }
        let extra = s.derived_parts(
            &selector.matchers,
            lo,
            hi,
            bytes.saturating_sub(result.charge as usize),
            |i, val| selector.matches(i, val),
            check,
        )?;
        let mut sources = BTreeSet::new();
        let orders = v.orders.read();
        for p in extra.partials {
            result.charge = result
                .charge
                .saturating_add(bincode::serialized_size(&p)?.saturating_add(64));
            ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
            sources.insert(p.source);
            let order = orders
                .get(p.source as usize)
                .context("missing rollup source order")?;
            result.partials.push((order, p));
        }
        result.matched = result
            .matched
            .saturating_add((sources.len() + extra.samples.len()) as u64);
        ensure!(
            result.matched <= series as u64,
            SelectionLimit::Series(series)
        );
        for row in extra.samples {
            result.charge = result
                .charge
                .saturating_add(bincode::serialized_size(&row)?.saturating_add(64));
            ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
            result.windows.push(row);
        }
    }
    Ok(())
}

fn compile_selectors(selectors: &[String]) -> Result<Vec<Selector>> {
    selectors
        .iter()
        .map(|s| super::compile_selector(s))
        .collect()
}

/// Match raw series IDs across all selectors and visit every derived rollup key.
#[allow(clippy::too_many_arguments)]
fn collect_matched_ids(
    s: &crate::storage::Snapshot,
    filters: &[Selector],
    lo: i64,
    hi: i64,
    bytes: usize,
    series: usize,
    check: impl Fn() -> Result<()> + Copy,
    mut on_derived_key: impl FnMut(Vec<u8>),
) -> Result<Vec<u32>> {
    let mut ids = Vec::new();
    for f in filters {
        check()?;
        ids.extend(s.try_matching(&f.matchers, series, |i, v| f.matches(i, v), check)?);
        ids.sort_unstable();
        ids.dedup();
        ensure!(ids.len() <= series, SelectionLimit::Series(series));
        let extra = s.derived_parts(
            &f.matchers,
            lo,
            hi,
            bytes,
            |i, val| f.matches(i, val),
            check,
        )?;
        for (key, _) in extra.samples {
            on_derived_key(key);
        }
        for p in extra.partials {
            on_derived_key(p.key);
        }
    }
    Ok(ids)
}

#[allow(clippy::too_many_arguments)]
fn scan_labels(
    views: &[Arc<Lease>],
    selectors: &[String],
    lo: i64,
    hi: i64,
    bytes: usize,
    series: usize,
    result: &mut ScanResult,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let filters = compile_selectors(selectors)?;
    for view in views {
        let s = &view.snapshot;
        let mut keys = BTreeSet::new();
        let ids = if filters.is_empty() {
            result
                .derived
                .extend(s.derived_names().into_iter().map(String::into_bytes));
            s.try_matching(&[], series, |_, _| false, check)?
        } else {
            collect_matched_ids(s, &filters, lo, hi, bytes, series, check, |key| {
                keys.insert(key);
            })?
        };
        for batch in ids.chunks(1024) {
            check()?;
            let present = s.present(batch, lo, hi)?;
            keys.extend(
                s.keys(batch)
                    .into_iter()
                    .zip(present)
                    .filter_map(|(key, ok)| ok.then_some(key))
                    .map(|key| match &s.config().cluster_ha {
                        Some(ha) => ha.logical(&key).into_owned(),
                        None => key,
                    }),
            );
        }
        for key in keys {
            result.matched = result.matched.saturating_add(1);
            result.charge = result.charge.saturating_add((key.len() + 4) as u64);
            ensure!(
                result.matched <= series as u64,
                SelectionLimit::Series(series)
            );
            ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
            result.rows.push(Row {
                key,
                ..Default::default()
            });
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn scan_label_names(
    views: &[Arc<Lease>],
    selectors: &[String],
    lo: i64,
    hi: i64,
    bytes: usize,
    series: usize,
    result: &mut ScanResult,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let filters = compile_selectors(selectors)?;
    let mut names = BTreeSet::new();
    for view in views {
        let s = &view.snapshot;
        let matched = if filters.is_empty() {
            None
        } else {
            Some(collect_matched_ids(
                s,
                &filters,
                lo,
                hi,
                bytes,
                series,
                check,
                |key| {
                    for (k, _) in crate::model::labels(&key) {
                        names.insert(k.to_owned());
                    }
                },
            )?)
        };
        names.extend(s.label_names(matched.as_deref(), lo, hi, check)?);
    }
    for name in names {
        result.charge = result.charge.saturating_add((name.len() + 4) as u64);
        ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
        result.derived.push(name.into_bytes());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn scan_label_values(
    views: &[Arc<Lease>],
    name: &str,
    selectors: &[String],
    lo: i64,
    hi: i64,
    bytes: usize,
    series: usize,
    result: &mut ScanResult,
    check: impl Fn() -> Result<()> + Copy,
) -> Result<()> {
    let filters = compile_selectors(selectors)?;
    let mut values = BTreeSet::new();
    for view in views {
        let s = &view.snapshot;
        let matched = if filters.is_empty() {
            if name == crate::model::NAME {
                values.extend(s.derived_names());
            }
            None
        } else {
            Some(collect_matched_ids(
                s,
                &filters,
                lo,
                hi,
                bytes,
                series,
                check,
                |key| {
                    let v = crate::model::label(&key, name);
                    if !v.is_empty() {
                        values.insert(v.to_owned());
                    }
                },
            )?)
        };
        values.extend(s.label_values(name, matched.as_deref(), lo, hi, check)?);
    }
    for val in values {
        result.charge = result.charge.saturating_add((val.len() + 4) as u64);
        ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
        result.derived.push(val.into_bytes());
    }
    Ok(())
}

// Every key window is folded in the registration order of its original
// series. Arrival order and local dictionary IDs cannot change the result.
pub fn finish_rollups(out: &mut ScanResult) -> Result<()> {
    if out.windows.is_empty() && out.partials.is_empty() {
        return Ok(());
    }
    use std::collections::BTreeMap;
    let mut rows = BTreeMap::<Vec<u8>, Vec<crate::model::Point>>::new();
    for (key, values) in out.windows.drain(..) {
        rows.entry(key).or_default().extend(values);
    }
    out.partials.sort_unstable_by(|(a, x), (b, y)| {
        x.key.cmp(&y.key).then(x.end.cmp(&y.end)).then(a.cmp(b))
    });
    let mut partials = out.partials.drain(..).peekable();
    while let Some((mut prior, mut group)) = partials.next() {
        while let Some((next, more)) =
            partials.next_if(|(_, p)| p.key == group.key && p.end == group.end)
        {
            ensure!(prior != next, "duplicate rollup source");
            group.merge(more)?;
            prior = next;
        }
        let point = group.point()?;
        rows.entry(group.key).or_default().push(point);
    }
    for (key, mut points) in rows {
        points.sort_unstable_by_key(|p| p.ts);
        ensure!(
            points.windows(2).all(|w| w[0].ts < w[1].ts),
            "overlap between sealed and live windows"
        );
        let mut body = Vec::new();
        row_body(&mut body, &points, None);
        out.rows.push(Row {
            order: Order {
                received: i64::MAX,
                ..Default::default()
            },
            key,
            body,
            column_points: 0,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        Orders,
        machine::Machine,
        wire::{
            Id, WINDOW_PARTIAL_FOLD_INPUTS_VERSION, WINDOW_PARTIAL_FOLD_VERSION, WINDOW_VERSION,
        },
    };
    use crate::config::Config;
    use crate::model::{Batch, NAME, SampleRef};
    use crate::storage::replica::Shared;
    use crate::tenant::auth::{Action, Grant};
    use std::time::Duration;

    fn make_grant(tenant: crate::tenant::TenantId) -> Grant {
        Grant {
            ingress: 1,
            actor: [0; 32],
            delegate: None,
            tenant,
            auth_epoch: 1,
            policy_version: 1,
            dictionary: 1,
            request: [0; 16],
            until: crate::storage::now_ms() + 60_000,
            action: Action::Read,
        }
    }

    #[test]
    fn partial_fold_scan_executes_on_real_leases_and_matches_direct_eval() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let tenant: crate::tenant::TenantId = "101".parse().unwrap();
        let cfg = Config {
            data_dir: tmp.path().into(),
            expected_series: 16,
            ..Default::default()
        };
        let shared = Shared::new(
            4,
            crate::storage::object::Pool::new(&cfg.platform, "test", tmp.path()),
            Arc::new(crate::storage::replica::NoopWindows),
        );
        // Create two disjoint shards (slot 0 and slot 1) with replicas on two simulated nodes.
        let build_slot = |slot: u32, replica: &str, hosts: &[(&str, f64)]| -> Result<Arc<Lease>> {
            let dir = tmp.path().join(format!("slot-{slot}-{replica}"));
            std::fs::create_dir_all(&dir)?;
            let mut db = crate::storage::replica::Replica::open(cfg.clone(), &shared, &dir, true)?;
            let mut batch = Batch::default();
            for &(host, base) in hosts {
                let key = batch.key(&mut [(NAME, "rpc_total"), ("job", "api"), ("host", host)])?;
                for step in 0..6 {
                    batch.push(
                        key,
                        SampleRef::float(10_000 + step * 5_000, base + (step as f64) * 2.0),
                    )?;
                }
            }
            let (_, created) = db.commit(batch, 60_000)?;
            let mut orders = Orders::default();
            for idx in created {
                orders.push(Order {
                    received: 100 + slot as i64,
                    id: Id(slot as u64, 1),
                    ordinal: idx as u32,
                });
            }
            let snap = db.snapshot(60_000);
            let grant = make_grant(tenant);
            let ticket = crate::cluster::wire::Ticket {
                grant,
                shard: slot,
                epoch: 2,
                policy: 1,
                applied: 1,
                id: Id(slot as u64 + 1, if replica == "a" { 1 } else { 2 }),
            };
            let work = tempfile::tempdir_in(tmp.path())?;
            Ok(Arc::new(crate::cluster::machine::Lease::for_test(
                ticket,
                snap,
                Arc::new(parking_lot::RwLock::new(orders)),
                Arc::new(work),
            )))
        };

        let s0_a = build_slot(0, "a", &[("h0", 10.0), ("h1", 20.0)])?;
        let s0_b = build_slot(0, "b", &[("h0", 10.0), ("h1", 20.0)])?;
        let s1_a = build_slot(1, "a", &[("h2", 5.0), ("h3", 30.0)])?;
        let s1_b = build_slot(1, "b", &[("h2", 5.0), ("h3", 30.0)])?;
        let _ = std::any::type_name::<Machine>();

        let memo = super::super::WindowCache::new(4 << 20);
        let until = Instant::now() + Duration::from_secs(10);
        let cancelled = AtomicBool::new(false);

        for (agg, func, param, expected_last) in [
            ("min", "last_over_time", None, 15.0),
            ("max", "last_over_time", None, 40.0),
            ("count", "last_over_time", None, 4.0),
            ("group", "last_over_time", None, 1.0),
            ("min", "quantile_over_time", Some(0.5), 10.0),
            ("max", "deriv", None, 0.4),
        ] {
            let plan = serde_json::to_vec(&serde_json::json!({
                "Matchers": [{"name": "__name__", "op": 0, "value": "rpc_total"}],
                "Function": func,
                "Aggregate": agg,
                "Grouping": ["job"],
                "Without": false,
                "Start": 15_000,
                "End": 35_000,
                "Step": 10_000,
                "Window": 30_000,
                "MaxSamples": 50_000_000,
                "Param": param
            }))?;
            assert!(super::super::plan_partial_fold_eligible(&plan));

            let mut r0_eval = scan(
                std::slice::from_ref(&s0_a),
                Scan::Window {
                    version: WINDOW_PARTIAL_FOLD_VERSION,
                    plan: plan.clone(),
                },
                8 << 20,
                1000,
                until,
                &cancelled,
                &memo,
            )?;
            r0_eval.coverage = vec![s0_a.ticket.clone()];
            assert!(!r0_eval.fallback, "{agg}({func}) fell back on eval0!");
            assert!(r0_eval.fold.as_ref().is_some_and(|f| !f.data.is_empty()));

            let mut r0_vote = scan(
                std::slice::from_ref(&s0_b),
                Scan::Window {
                    version: WINDOW_PARTIAL_FOLD_INPUTS_VERSION,
                    plan: plan.clone(),
                },
                8 << 20,
                1000,
                until,
                &cancelled,
                &memo,
            )?;
            r0_vote.coverage = vec![s0_b.ticket.clone()];
            assert!(!r0_vote.fallback);
            assert!(r0_vote.fold.as_ref().is_some_and(|f| f.data.is_empty()));

            let mut r1_eval = scan(
                std::slice::from_ref(&s1_b),
                Scan::Window {
                    version: WINDOW_PARTIAL_FOLD_VERSION,
                    plan: plan.clone(),
                },
                8 << 20,
                1000,
                until,
                &cancelled,
                &memo,
            )?;
            r1_eval.coverage = vec![s1_b.ticket.clone()];
            assert!(!r1_eval.fallback);

            let mut r1_vote = scan(
                std::slice::from_ref(&s1_a),
                Scan::Window {
                    version: WINDOW_PARTIAL_FOLD_INPUTS_VERSION,
                    plan: plan.clone(),
                },
                8 << 20,
                1000,
                until,
                &cancelled,
                &memo,
            )?;
            r1_vote.coverage = vec![s1_a.ticket.clone()];
            assert!(!r1_vote.fallback);

            let combined = crate::cluster::merge::combine(
                vec![r0_eval, r0_vote, r1_eval, r1_vote],
                &Scan::Window {
                    version: WINDOW_VERSION,
                    plan,
                },
                8 << 20,
                1000,
                None,
                || Ok(()),
            )?;
            assert!(!combined.fallback, "combine fell back for {agg}({func})");
            let fold = combined.fold.context("missing combined fold")?;
            let series = crate::query::decode_bridge_series(&fold.data)?;
            assert_eq!(series.len(), 1);
            let last = series[0].floats.last().unwrap().val;
            assert!(
                (last - expected_last).abs() < 1e-9,
                "{agg}({func}): got {last}, expected {expected_last}"
            );
        }

        // Invalid quantile_over_time parameter (-0.1 or 1.5) must cleanly return fallback=true.
        for bad_q in [-0.1, 1.5] {
            let bad_plan = serde_json::to_vec(&serde_json::json!({
                "Matchers": [{"name": "__name__", "op": 0, "value": "rpc_total"}],
                "Function": "quantile_over_time",
                "Aggregate": "min",
                "Grouping": ["job"],
                "Without": false,
                "Start": 15_000,
                "End": 35_000,
                "Step": 10_000,
                "Window": 30_000,
                "MaxSamples": 50_000_000,
                "Param": bad_q
            }))?;
            let res = scan(
                std::slice::from_ref(&s0_a),
                Scan::Window {
                    version: WINDOW_PARTIAL_FOLD_VERSION,
                    plan: bad_plan,
                },
                8 << 20,
                1000,
                until,
                &cancelled,
                &memo,
            )?;
            assert!(res.fallback);
        }
        Ok(())
    }
}
