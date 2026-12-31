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
            let mut columns = crate::storage::Columns::default();
            let selector = Selector::remote(serde_json::from_slice::<Vec<Matcher>>(&matchers)?)?;
            for v in views {
                check()?;
                let s = &v.snapshot;
                let ids = s.try_matching(
                    &selector.matchers,
                    series.saturating_sub(result.matched as usize),
                    |i, val| selector.matches(i, val),
                    check,
                )?;
                result.matched += ids.len() as u64;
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
                        let mut cost =
                            key.len() + 12 + prefix.as_ref().map_or(0, |p| 16 + p.detail.len());
                        let points = match row {
                            Selected::Plain(p)
                                if p.len() >= crate::storage::Columns::MIN_POINTS =>
                            {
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
                        result.charge += cost as u64;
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
                    result.charge += bincode::serialized_size(&p)? + 64;
                    sources.insert(p.source);
                    let order = orders
                        .get(p.source as usize)
                        .context("missing rollup source order")?;
                    result.partials.push((order, p));
                }
                result.matched += (sources.len() + extra.samples.len()) as u64;
                for row in extra.samples {
                    result.charge += bincode::serialized_size(&row)? + 64;
                    result.windows.push(row);
                }
            }
        }
        Scan::Labels { selectors, lo, hi } => {
            let filters = selectors
                .iter()
                .map(|s| super::compile_selector(s))
                .collect::<Result<Vec<_>>>()?;
            for view in views {
                let s = &view.snapshot;
                let mut keys = BTreeSet::new();
                let mut ids = vec![];
                if filters.is_empty() {
                    ids = s.try_matching(&[], series, |_, _| false, check)?;
                    result
                        .derived
                        .extend(s.derived_names().into_iter().map(String::into_bytes));
                } else {
                    for f in &filters {
                        check()?;
                        ids.extend(s.try_matching(
                            &f.matchers,
                            series,
                            |i, v| f.matches(i, v),
                            check,
                        )?);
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
                        keys.extend(extra.samples.into_iter().map(|(key, _)| key));
                        keys.extend(extra.partials.into_iter().map(|p| p.key));
                    }
                }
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
                    result.matched += 1;
                    result.charge += (key.len() + 4) as u64;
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
        }
        Scan::LabelNames { selectors, lo, hi } => {
            let filters = selectors
                .iter()
                .map(|s| super::compile_selector(s))
                .collect::<Result<Vec<_>>>()?;
            let mut names = BTreeSet::new();
            for view in views {
                let s = &view.snapshot;
                let matched = if filters.is_empty() {
                    None
                } else {
                    let mut ids = vec![];
                    for f in &filters {
                        check()?;
                        ids.extend(s.try_matching(
                            &f.matchers,
                            series,
                            |i, v| f.matches(i, v),
                            check,
                        )?);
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
                        for key in extra
                            .samples
                            .into_iter()
                            .map(|(k, _)| k)
                            .chain(extra.partials.into_iter().map(|p| p.key))
                        {
                            for (k, _) in crate::model::labels(&key) {
                                names.insert(k.to_owned());
                            }
                        }
                    }
                    Some(ids)
                };
                names.extend(s.label_names(matched.as_deref(), lo, hi, check)?);
            }
            for name in names {
                result.charge += (name.len() + 4) as u64;
                ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
                result.derived.push(name.into_bytes());
            }
        }
        Scan::LabelValues {
            name,
            selectors,
            lo,
            hi,
        } => {
            let filters = selectors
                .iter()
                .map(|s| super::compile_selector(s))
                .collect::<Result<Vec<_>>>()?;
            let mut values = BTreeSet::new();
            for view in views {
                let s = &view.snapshot;
                let matched = if filters.is_empty() {
                    if name == crate::model::NAME {
                        values.extend(s.derived_names());
                    }
                    None
                } else {
                    let mut ids = vec![];
                    for f in &filters {
                        check()?;
                        ids.extend(s.try_matching(
                            &f.matchers,
                            series,
                            |i, v| f.matches(i, v),
                            check,
                        )?);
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
                        for key in extra
                            .samples
                            .into_iter()
                            .map(|(k, _)| k)
                            .chain(extra.partials.into_iter().map(|p| p.key))
                        {
                            let v = crate::model::label(&key, &name);
                            if !v.is_empty() {
                                values.insert(v.to_owned());
                            }
                        }
                    }
                    Some(ids)
                };
                values.extend(s.label_values(&name, matched.as_deref(), lo, hi, check)?);
            }
            for val in values {
                result.charge += (val.len() + 4) as u64;
                ensure!(result.charge <= bytes as u64, SelectionLimit::Memory);
                result.derived.push(val.into_bytes());
            }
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
                result.charge += state.len() as u64;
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
