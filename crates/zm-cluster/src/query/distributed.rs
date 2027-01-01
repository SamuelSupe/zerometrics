//! Scan immutable replica versions using the upstream matcher implementation.
use super::{Matcher, Selected, Selector, detailed_bytes, row_body};
use crate::cluster::machine::Lease;
use crate::cluster::select::Reader;
use crate::cluster::wire::{self as w, Order, Row, Scan, ScanResult, Source};
use crate::model::{self, Point};
use crate::storage::{Columns, SelectionLimit, Snapshot, floats::Unsupported};
use anyhow::{Context as _, Result, ensure};
use bincode::serialized_size;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::time::Instant;

struct ScanCtx<'a, F>(&'a [Arc<Lease>], i64, i64, usize, usize, F);
pub(super) fn plain_row(order: Order, key: Vec<u8>, body: Vec<u8>) -> Row {
    Row {
        order,
        key,
        body,
        column_points: 0,
    }
}
fn add_charge(res: &mut ScanResult, add: u64, limit: usize) -> Result<()> {
    res.charge = res.charge.saturating_add(add);
    ensure!(res.charge <= limit as u64, SelectionLimit::Memory);
    Ok(())
}
fn add_matched(res: &mut ScanResult, add: u64, limit: usize) -> Result<()> {
    res.matched = res.matched.saturating_add(add);
    ensure!(res.matched <= limit as u64, SelectionLimit::Series(limit));
    Ok(())
}
fn fallback() -> ScanResult {
    ScanResult {
        fallback: true,
        ..Default::default()
    }
}
pub(super) fn select(
    r: &Reader,
    req: &[u8],
    lo: i64,
    hi: i64,
    rem: usize,
) -> Result<(Vec<u8>, usize)> {
    let scan = Scan::Raw {
        matchers: req.to_vec(),
        lo,
        hi,
    };
    let data = r.blocking_scan(scan, rem.checked_sub(5).context("query memory limit")?)?;
    let mut out = Vec::with_capacity(data.charge as usize + 5);
    out.push(1);
    out.extend_from_slice(&u32::try_from(data.rows.len())?.to_le_bytes());
    let mut scratch = Vec::new();
    for row in data.rows {
        super::append_key(&mut out, &row.key);
        if row.column_points == 0 {
            out.extend_from_slice(&row.body);
        } else {
            let (pts, free) = (row.column_points as usize, rem.saturating_sub(out.len()));
            ensure!(pts * 16 + 8 <= free, SelectionLimit::Memory);
            out.extend_from_slice(&row.column_points.to_le_bytes());
            Columns::unpack(&row.body, pts, &mut scratch, |p| {
                super::pair_values(&mut out, p)
            })?;
            out.extend_from_slice(&0u32.to_le_bytes());
        }
    }
    ensure!(out.len() <= rem, "query selection exceeds memory budget");
    let logical = out.len().max(data.charge as usize + 5);
    Ok((out, logical))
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
    let mut res = ScanResult::default();
    let check = || {
        ensure!(!cancelled.load(Relaxed), "scan cancelled");
        ensure!(views.iter().all(|v| v.valid()), "tenant lease revoked");
        ensure!(Instant::now() < until, "scan deadline exceeded");
        Ok(())
    };
    let mut seen = BTreeSet::new();
    let uniq = views.iter().all(|v| seen.insert(v.ticket.shard));
    ensure!(uniq, "overlapping shard ranges");
    let mk = |lo, hi| ScanCtx(views, lo, hi, bytes, series, check);
    let r = &mut res;
    use Scan as S;
    match spec {
        S::Window { version: v, plan } => {
            let ok = matches!(v, w::WINDOW_VERSION | w::WINDOW_INPUTS_VERSION)
                || w::window_folded(v)
                || w::window_partial_folded(v);
            if !ok {
                return Ok(fallback());
            }
            match super::batch::push(views, (&plan, v), (bytes, series), r, memo, check) {
                Ok(()) => {}
                Err(e) if e.is::<Unsupported>() => return Ok(fallback()),
                Err(e) => return Err(e),
            }
        }
        S::Raw { matchers, lo, hi } => scan_raw(&mk(lo, hi), &matchers, r)?,
        S::Labels { selectors, lo, hi } => meta(&mk(lo, hi), &selectors, None, true, r)?,
        S::LabelNames { selectors, lo, hi } => meta(&mk(lo, hi), &selectors, None, false, r)?,
        S::LabelValues {
            name,
            selectors,
            lo,
            hi,
        } => meta(&mk(lo, hi), &selectors, Some(&name), false, r)?,
        S::Archive | S::Usage => {
            for v in views {
                check()?;
                let st = if matches!(spec, S::Archive) {
                    serde_json::to_vec(&v.snapshot.archive_status())?
                } else {
                    serde_json::to_vec(&v.snapshot.storage_usage()?)?
                };
                add_charge(r, st.len() as u64, bytes)?;
                r.archives.push(st);
            }
        }
        S::Metadata => {
            if let Some(first) = views.first() {
                let meta = first.snapshot.metadata();
                let same = views.iter().all(|v| v.snapshot.metadata() == meta);
                ensure!(same, "inconsistent metadata");
                r.metadata = (*meta).clone();
                r.charge = w::encode(&r.metadata)?.len() as u64;
            }
        }
    }
    check()?;
    ensure!(res.matched <= series as u64, SelectionLimit::Series(series));
    ensure!(res.charge <= bytes as u64, SelectionLimit::Memory);
    Ok(res)
}
fn scan_raw<F: Fn() -> Result<()> + Copy>(
    c: &ScanCtx<'_, F>,
    matchers: &[u8],
    res: &mut ScanResult,
) -> Result<()> {
    let mut columns = Columns::default();
    let sel = Selector::remote(serde_json::from_slice::<Vec<Matcher>>(matchers)?)?;
    for v in c.0 {
        (c.5)()?;
        let (s, lim) = (&v.snapshot, c.4.saturating_sub(res.matched as usize));
        let ids = s.try_matching(&sel.matchers, lim, |i, val| sel.matches(i, val), c.5)?;
        add_matched(res, ids.len() as u64, c.4)?;
        for batch in ids.chunks(1024) {
            (c.5)()?;
            let rem = c.3.saturating_sub(res.charge as usize);
            let rows = s.replica_rows(batch, c.1, c.2, rem, c.5)?;
            let (keys, orders) = (s.keys(batch), v.orders.read());
            for ((&id, key), (row, prefix, floor)) in batch.iter().zip(keys).zip(rows) {
                let (mut packed, mut count) = (vec![], 0);
                let p_sz = prefix.as_ref().map_or(0, |p| 16 + p.detail.len());
                let mut cost = key.len() + 12 + p_sz;
                let points = match row {
                    Selected::Plain(p) if p.len() >= Columns::MIN_POINTS => {
                        count = u32::try_from(p.len())?;
                        cost += p.len() * 16;
                        columns.pack(&p, &mut packed)?;
                        vec![]
                    }
                    Selected::Plain(p) => p
                        .into_iter()
                        .map(|[t, b]| Point {
                            ts: t as i64,
                            bits: b,
                            detail: Box::default(),
                        })
                        .collect(),
                    Selected::Detailed(p) => p,
                };
                add_charge(res, (cost + detailed_bytes(&points)) as u64, c.3)?;
                let order = orders.get(id as usize).context("missing logical order")?;
                res.sources.push(Source {
                    key,
                    order,
                    prefix,
                    points,
                    floor,
                    count,
                    packed,
                });
            }
        }
        let rem = c.3.saturating_sub(res.charge as usize);
        let extra = s.derived_parts(
            &sel.matchers,
            c.1,
            c.2,
            rem,
            |i, val| sel.matches(i, val),
            c.5,
        )?;
        let (mut sources, orders) = (BTreeSet::new(), v.orders.read());
        for p in extra.partials {
            add_charge(res, serialized_size(&p)?.saturating_add(64), c.3)?;
            sources.insert(p.source);
            let ord = orders.get(p.source as usize).context("missing order")?;
            res.partials.push((ord, p));
        }
        add_matched(res, (sources.len() + extra.samples.len()) as u64, c.4)?;
        for row in extra.samples {
            add_charge(res, serialized_size(&row)?.saturating_add(64), c.3)?;
            res.windows.push(row);
        }
    }
    Ok(())
}
fn collect_matched_ids<F: Fn() -> Result<()> + Copy>(
    c: &ScanCtx<'_, F>,
    s: &Snapshot,
    filters: &[Selector],
    mut on_derived: impl FnMut(Vec<u8>),
) -> Result<Vec<u32>> {
    let mut ids = Vec::new();
    for f in filters {
        (c.5)()?;
        ids.extend(s.try_matching(&f.matchers, c.4, |i, v| f.matches(i, v), c.5)?);
        ids.sort_unstable();
        ids.dedup();
        ensure!(ids.len() <= c.4, SelectionLimit::Series(c.4));
        let extra = s.derived_parts(&f.matchers, c.1, c.2, c.3, |i, v| f.matches(i, v), c.5)?;
        extra.samples.into_iter().for_each(|(k, _)| on_derived(k));
        extra.partials.into_iter().for_each(|p| on_derived(p.key));
    }
    Ok(ids)
}
fn meta<F: Fn() -> Result<()> + Copy>(
    c: &ScanCtx<'_, F>,
    selectors: &[String],
    target: Option<&str>,
    full: bool,
    res: &mut ScanResult,
) -> Result<()> {
    let filters: Vec<_> = selectors
        .iter()
        .map(|s| super::compile_selector(s))
        .collect::<Result<_>>()?;
    let mut strings = BTreeSet::new();
    for view in c.0 {
        let s = &view.snapshot;
        if full {
            let mut keys = BTreeSet::new();
            let ids = if filters.is_empty() {
                res.derived
                    .extend(s.derived_names().into_iter().map(String::into_bytes));
                s.try_matching(&[], c.4, |_, _| false, c.5)?
            } else {
                collect_matched_ids(c, s, &filters, |k| _ = keys.insert(k))?
            };
            for batch in ids.chunks(1024) {
                (c.5)()?;
                let (present, ha) = (s.present(batch, c.1, c.2)?, s.config().cluster_ha.as_ref());
                for (k, ok) in s.keys(batch).into_iter().zip(present) {
                    if ok {
                        keys.insert(ha.map_or(k.clone(), |h| h.logical(&k).into_owned()));
                    }
                }
            }
            for key in keys {
                add_matched(res, 1, c.4)?;
                add_charge(res, (key.len() + 4) as u64, c.3)?;
                res.rows.push(plain_row(Order::default(), key, vec![]));
            }
        } else {
            let matched = if filters.is_empty() {
                if target == Some(model::NAME) {
                    strings.extend(s.derived_names());
                }
                None
            } else {
                Some(collect_matched_ids(c, s, &filters, |k| match target {
                    Some(n) => {
                        let v = model::label(&k, n);
                        if !v.is_empty() {
                            strings.insert(v.to_owned());
                        }
                    }
                    None => strings.extend(model::labels(&k).map(|(k, _)| k.to_owned())),
                })?)
            };
            let m = matched.as_deref();
            let list = match target {
                Some(n) => s.label_values(n, m, c.1, c.2, c.5)?,
                None => s.label_names(m, c.1, c.2, c.5)?,
            };
            strings.extend(list);
        }
    }
    for item in strings {
        add_charge(res, (item.len() + 4) as u64, c.3)?;
        res.derived.push(item.into_bytes());
    }
    Ok(())
}
pub fn finish_rollups(out: &mut ScanResult) -> Result<()> {
    if out.windows.is_empty() && out.partials.is_empty() {
        return Ok(());
    }
    let mut rows = BTreeMap::<Vec<u8>, Vec<Point>>::new();
    for (k, v) in out.windows.drain(..) {
        rows.entry(k).or_default().extend(v);
    }
    out.partials.sort_unstable_by(|(a, x), (b, y)| {
        x.key.cmp(&y.key).then(x.end.cmp(&y.end)).then(a.cmp(b))
    });
    let mut partials = out.partials.drain(..).peekable();
    while let Some((mut prior, mut g)) = partials.next() {
        while let Some((next, more)) = partials.next_if(|(_, p)| p.key == g.key && p.end == g.end) {
            ensure!(prior != next, "duplicate rollup source");
            g.merge(more)?;
            prior = next;
        }
        rows.entry(g.key.clone()).or_default().push(g.point()?);
    }
    for (key, mut pts) in rows {
        pts.sort_unstable_by_key(|p| p.ts);
        let ok = pts.windows(2).all(|w| w[0].ts < w[1].ts);
        ensure!(ok, "overlap between sealed and live windows");
        let mut body = Vec::new();
        row_body(&mut body, &pts, None);
        let order = Order {
            received: i64::MAX,
            ..Default::default()
        };
        out.rows.push(plain_row(order, key, body));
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
