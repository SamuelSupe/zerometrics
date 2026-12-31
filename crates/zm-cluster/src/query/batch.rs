//! Conservative execution of a single float selector and optional grouping.
//! Directly emits Prometheus JSON without crossing any CGO boundary.
use super::{Context, Matcher, append_pairs};
use crate::{
    kernel::steps::{Slot, add},
    model,
};
use anyhow::{Result, ensure};
use hashbrown::HashMap;
use rayon::prelude::*;
use serde::Deserialize;
use std::sync::atomic::Ordering::Relaxed;
use zm_promql::{BatchMatrix, BatchPlan, CompiledSelector, FPoint, Labels, Series};

mod distributed;
mod fold;
mod memo;
mod windows;
pub(crate) use distributed::check_window_sample_budget;
pub(super) use distributed::push;
pub use distributed::{plan_partial_fold_eligible, window_bounds};
pub use fold::combine_partial;
pub use memo::WindowCache;
use windows::{Function, Windows};

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Plan {
    matchers: Vec<Matcher>,
    function: Function,
    aggregate: Aggregate,
    grouping: Option<Vec<String>>,
    without: bool,
    start: i64,
    end: i64,
    step: i64,
    window: i64,
    max_samples: usize,
    #[serde(default)]
    param: Option<f64>,
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Aggregate {
    #[serde(rename = "")]
    Plain,
    Sum,
    Avg,
    Count,
    Max,
    Min,
    Group,
}

trait SlotExt {
    fn push(&mut self, op: Aggregate, f: f64, n: u32);
    fn finish(self, op: Aggregate, n: u32) -> f64;
}

impl SlotExt for Slot {
    #[inline]
    fn push(&mut self, op: Aggregate, f: f64, n: u32) {
        if n == 1 {
            self.value = f;
            return;
        }
        match op {
            Aggregate::Sum | Aggregate::Avg => add(&mut self.value, &mut self.correction, f),
            Aggregate::Max if self.value < f => self.value = f,
            Aggregate::Min if self.value > f => self.value = f,
            _ => {}
        }
    }
    fn finish(self, op: Aggregate, n: u32) -> f64 {
        let n = n as f64;
        match op {
            Aggregate::Sum => self.value + self.correction,
            Aggregate::Avg => self.value / n + self.correction / n,
            Aggregate::Count => n,
            Aggregate::Group => 1.,
            _ => self.value,
        }
    }
}

impl Plan {
    fn key(&self, key: &[u8], out: &mut Vec<u8>) -> Result<()> {
        out.clear();
        let mut offset = 0;
        for (k, v) in model::labels(key) {
            // Removing metadata can merge two series before grouping.
            ensure!(!matches!(k, "__type__" | "__unit__"), "metadata labels");
            let end = offset + 4 + k.len() + v.len();
            let name = k == model::NAME;
            let dropped =
                name && !matches!(self.function, Function::LastOverTime | Function::Selector);
            let keep = if self.aggregate == Aggregate::Plain {
                true
            } else {
                let member = self
                    .grouping
                    .as_ref()
                    .is_some_and(|g| g.iter().any(|s| s == k));
                if self.without {
                    !name && !member
                } else {
                    member
                }
            };
            if keep && !dropped {
                out.extend_from_slice(&key[offset..end]);
            }
            offset = end;
        }
        Ok(())
    }
}

struct Group {
    key: Vec<u8>,
    slots: Vec<Slot>,
    // A single count suffices until a series misses any step. Expand
    // exactly once so later dense rows retain every earlier gap.
    uniform: u32,
    counts: Vec<u32>,
}

type BatchRow = (Vec<u8>, Vec<[u64; 2]>);

/// Decode compact `[u32 count]([u32 klen][key][u32 n][n*16 pairs][u32 0])...` into rows.
pub(crate) fn decode_bridge_rows(mut data: &[u8]) -> Result<Vec<BatchRow>> {
    let take_u32 = |d: &mut &[u8], msg: &'static str| -> Result<usize> {
        let head = d.first_chunk::<4>().ok_or_else(|| anyhow::anyhow!(msg))?;
        *d = &d[4..];
        Ok(u32::from_le_bytes(*head) as usize)
    };
    let count = take_u32(&mut data, "short batch frame")?;
    // Each row encodes at least klen(4) + n(4) + extra(4) = 12 bytes.
    ensure!(count <= data.len() / 12, "truncated batch row count");
    let mut rows = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let klen = take_u32(&mut data, "short batch key len")?;
        ensure!(data.len() >= klen, "short batch key");
        let (key_slice, rest) = data.split_at(klen);
        let key = key_slice.to_vec();
        data = rest;
        let n = take_u32(&mut data, "short batch point count")?;
        let pts_bytes = n
            .checked_mul(16)
            .ok_or_else(|| anyhow::anyhow!("batch points length overflow"))?;
        let need = pts_bytes
            .checked_add(4)
            .ok_or_else(|| anyhow::anyhow!("batch row length overflow"))?;
        ensure!(data.len() >= need, "short batch pairs");
        let (raw_pts, rest) = data.split_at(pts_bytes);
        let mut pts = Vec::with_capacity(n);
        for chunk in raw_pts.as_chunks::<16>().0 {
            let ts = u64::from_le_bytes([
                chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
            ]);
            let bits = u64::from_le_bytes([
                chunk[8], chunk[9], chunk[10], chunk[11], chunk[12], chunk[13], chunk[14],
                chunk[15],
            ]);
            pts.push([ts, bits]);
        }
        data = rest;
        let extra = take_u32(&mut data, "short batch extra")?;
        ensure!(extra == 0, "unexpected detail in batch floats");
        rows.push((key, pts));
    }
    ensure!(data.is_empty(), "trailing bytes in batch floats");
    Ok(rows)
}

fn rows_to_series(rows: Vec<BatchRow>) -> Result<Vec<Series>> {
    let mut out = Vec::with_capacity(rows.len());
    for (key, pts) in rows {
        let metric = Labels::from_canonical_key(&key)?;
        let floats = pts
            .into_iter()
            .map(|[ts, bits]| FPoint {
                ts: ts as i64,
                val: f64::from_bits(bits),
                st: 0,
            })
            .collect();
        out.push(Series {
            metric,
            floats,
            histograms: Vec::new(),
        });
    }
    Ok(out)
}

impl Context {
    fn batch_direct_rows(
        &self,
        snapshot: &crate::storage::Snapshot,
        p: Plan,
        selector: &CompiledSelector,
    ) -> Result<(Vec<BatchRow>, usize, usize)> {
        self.check()?;
        let config = snapshot.config();
        let ids = snapshot.try_matching(
            &p.matchers,
            config.query_max_series,
            |i, v| selector.matches(i, v),
            || self.check(),
        )?;
        let low = p
            .start
            .checked_sub(p.window)
            .and_then(|v| v.checked_add(1))
            .ok_or_else(|| anyhow::anyhow!("invalid window bounds"))?;
        let mut windows = Windows::new(&p)?;
        let steps = windows.steps();
        let intermediate = ids.len().saturating_mul(steps).saturating_mul(8);
        ensure!(intermediate <= p.max_samples, "intermediate sample budget");
        let already = self.bytes.load(Relaxed);
        let budget = (config.query_memory_mib * 1024 * 1024)
            .saturating_sub(already)
            .min((p.max_samples - intermediate) * 16);
        let mut remaining = budget
            .checked_sub(5)
            .ok_or_else(|| anyhow::anyhow!("selection budget"))?;
        let mut groups: Vec<Group> = vec![];
        let mut by_key = HashMap::<Vec<u8>, usize>::new();
        let mut projected = Vec::new();
        let mut series = 0usize;
        let mut group_bytes = steps * size_of::<f64>();
        let mut indexes = Vec::new();
        let plain_agg = p.aggregate == Aggregate::Plain;
        let drop_name = !matches!(p.function, Function::LastOverTime | Function::Selector);
        struct ActiveGuard<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for ActiveGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        let active_now = snapshot.query_stats().active_batch.fetch_add(1, Relaxed) + 1;
        let _active_guard = ActiveGuard(&snapshot.query_stats().active_batch);
        // High-cardinality instant/short-range aggregation under low concurrency:
        // fetch spans and evaluate per-series values in parallel across chunks, then fold
        // deterministically in exact series order to preserve 0-ULP Neumaier rounding.
        if ids.len() >= 8192 && steps <= 4 && active_now <= 2 && !plain_agg {
            let chunk_sz = (ids.len() / 4).clamp(1024, 4096);
            let chunks: Vec<&[u32]> = ids.chunks(chunk_sz).collect();
            let per_chunk_budget = (remaining / chunks.len().max(1)).max(1024 * 1024);
            type ChunkEval = (Vec<(u32, Vec<f64>)>, usize);
            let chunk_results: Vec<ChunkEval> = chunks
                .par_iter()
                .map(|chunk| -> Result<ChunkEval> {
                    let mut local_rem = per_chunk_budget;
                    let mut local_win = Windows::new(&p)?;
                    let mut out = Vec::new();
                    for sub in chunk.chunks(1024) {
                        self.check()?;
                        let spans =
                            snapshot
                                .float_spans(sub, low, p.end, &mut local_rem, || self.check())?;
                        for (&id, span) in sub.iter().zip(&spans) {
                            let Some(span) = span else { continue };
                            let mut row = Vec::with_capacity(steps);
                            local_win.evaluate_row(span, &mut row, || self.check())?;
                            out.push((id, row));
                        }
                    }
                    Ok((out, per_chunk_budget - local_rem))
                })
                .collect::<Result<Vec<_>>>()?;
            for (chunk_rows, used_bytes) in chunk_results {
                remaining = remaining
                    .checked_sub(used_bytes)
                    .ok_or_else(|| anyhow::anyhow!("selection budget"))?;
                if chunk_rows.is_empty() {
                    continue;
                }
                indexes.clear();
                snapshot.with_catalog(|cat| -> Result<()> {
                    for (id, _) in &chunk_rows {
                        series += 1;
                        let key_len = cat.project_key(
                            *id,
                            p.grouping.as_deref(),
                            p.without,
                            plain_agg,
                            drop_name,
                            &mut projected,
                        )?;
                        remaining = remaining
                            .checked_sub(12 + key_len)
                            .ok_or_else(|| anyhow::anyhow!("key budget"))?;
                        let group = if let Some(i) = by_key.get(&projected) {
                            *i
                        } else {
                            group_bytes += steps * (size_of::<Slot>() + size_of::<u32>())
                                + 2 * projected.len()
                                + 160;
                            ensure!(group_bytes <= budget.min(64 * 1024 * 1024), "large result");
                            let i = groups.len();
                            groups.push(Group {
                                key: projected.clone(),
                                slots: vec![Slot::default(); steps],
                                uniform: 0,
                                counts: Vec::new(),
                            });
                            by_key.insert(projected.clone(), i);
                            i
                        };
                        indexes.push(group);
                    }
                    Ok(())
                })?;
                for ((_, row), &idx) in chunk_rows.iter().zip(&indexes) {
                    let group = &mut groups[idx];
                    let dense = row.iter().all(|v| !v.is_nan());
                    if !dense && group.counts.is_empty() {
                        group.counts.resize(steps, group.uniform);
                    }
                    if group.counts.is_empty() {
                        group.uniform += 1;
                    }
                    for (i, (slot, &v)) in group.slots.iter_mut().zip(row).enumerate() {
                        if v.is_nan() {
                            continue;
                        }
                        let n = if group.counts.is_empty() {
                            group.uniform
                        } else {
                            group.counts[i] += 1;
                            group.counts[i]
                        };
                        slot.push(p.aggregate, v, n);
                    }
                }
            }
        } else {
            for batch in ids.chunks(1024) {
                self.check()?;
                let spans =
                    snapshot.float_spans(batch, low, p.end, &mut remaining, || self.check())?;
                indexes.clear();
                snapshot.with_catalog(|cat| -> Result<()> {
                    for (&id, span) in batch.iter().zip(&spans) {
                        if span.is_none() {
                            continue;
                        }
                        series += 1;
                        let key_len = cat.project_key(
                            id,
                            p.grouping.as_deref(),
                            p.without,
                            plain_agg,
                            drop_name,
                            &mut projected,
                        )?;
                        remaining = remaining
                            .checked_sub(12 + key_len)
                            .ok_or_else(|| anyhow::anyhow!("key budget"))?;
                        let group = if let Some(i) = by_key.get(&projected) {
                            ensure!(p.aggregate != Aggregate::Plain, "duplicate result");
                            *i
                        } else {
                            group_bytes += steps * (size_of::<Slot>() + size_of::<u32>())
                                + 2 * projected.len()
                                + 160;
                            ensure!(group_bytes <= budget.min(64 * 1024 * 1024), "large result");
                            let i = groups.len();
                            groups.push(Group {
                                key: projected.clone(),
                                slots: vec![Slot::default(); steps],
                                uniform: 0,
                                counts: Vec::new(),
                            });
                            by_key.insert(projected.clone(), i);
                            i
                        };
                        indexes.push(group);
                    }
                    Ok(())
                })?;
                let present_spans: Vec<&_> = spans.iter().flatten().collect();
                if windows.is_heavy() && present_spans.len() >= 32 && steps >= 16 {
                    // Evaluate heavy per-series windows in parallel, then fold into groups
                    // in exact deterministic series order to preserve 0-ULP Neumaier rounding.
                    let chunk_sz = (present_spans.len() / 8).clamp(8, 64);
                    let evaluated: Vec<Vec<f64>> = present_spans
                        .par_chunks(chunk_sz)
                        .map(|chunk| -> Result<Vec<Vec<f64>>> {
                            let mut local = Windows::new(&p)?;
                            let mut out = Vec::with_capacity(chunk.len());
                            for (j, span) in chunk.iter().enumerate() {
                                if j % 8 == 0 {
                                    self.check()?;
                                }
                                let mut row = Vec::with_capacity(steps);
                                local.evaluate_row(span, &mut row, || self.check())?;
                                out.push(row);
                            }
                            Ok(out)
                        })
                        .collect::<Result<Vec<_>>>()?
                        .into_iter()
                        .flatten()
                        .collect();
                    for (row, &idx) in evaluated.iter().zip(&indexes) {
                        let group = &mut groups[idx];
                        let dense = row.iter().all(|v| !v.is_nan());
                        if !dense && group.counts.is_empty() {
                            group.counts.resize(steps, group.uniform);
                        }
                        let fast_acc = dense
                            && group.counts.is_empty()
                            && group.uniform > 0
                            && matches!(p.aggregate, Aggregate::Sum | Aggregate::Avg)
                            && steps >= 64;
                        if group.counts.is_empty() {
                            group.uniform += 1;
                        }
                        if fast_acc {
                            crate::kernel::steps::accumulate(&mut group.slots, row);
                        } else {
                            for (i, (slot, &v)) in group.slots.iter_mut().zip(row).enumerate() {
                                if v.is_nan() {
                                    continue;
                                }
                                let n = if group.counts.is_empty() {
                                    group.uniform
                                } else {
                                    group.counts[i] += 1;
                                    group.counts[i]
                                };
                                slot.push(p.aggregate, v, n);
                            }
                        }
                    }
                } else {
                    for (i, (span, &idx)) in present_spans.into_iter().zip(&indexes).enumerate() {
                        if i % 32 == 0 {
                            self.check()?;
                        }
                        windows.evaluate(span, &mut groups[idx], || self.check())?;
                    }
                }
            }
        }
        let mut rows = Vec::with_capacity(groups.len());
        for group in groups {
            let mut pairs = Vec::with_capacity(steps);
            for (i, slot) in group.slots.into_iter().enumerate() {
                let n = group.counts.get(i).copied().unwrap_or(group.uniform);
                if n > 0 {
                    let v = slot.finish(p.aggregate, n);
                    ensure!(v.is_finite(), "non-finite result");
                    pairs.push([(p.start + i as i64 * p.step) as u64, v.to_bits()]);
                }
            }
            if !pairs.is_empty() {
                rows.push((group.key, pairs));
            }
        }
        self.check()?;
        let used = budget - remaining;
        Ok((rows, used, series))
    }

    fn execute_batch_rows(
        &self,
        plan: &BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<(Vec<BatchRow>, usize, usize)>> {
        if !self.snapshot.config().batch_queries
            || self.snapshot.config().quotas.query_max_samples.is_some()
        {
            return None;
        }
        let req = serde_json::to_vec(plan).ok()?;
        let stats = self.snapshot.query_stats();
        let result = match &self.snapshot {
            super::Source::Local(s) => serde_json::from_slice::<Plan>(&req)
                .map_err(anyhow::Error::from)
                .and_then(|p| self.batch_direct_rows(s, p, selector)),
            super::Source::Cluster(reader) => {
                use crate::cluster::wire::Scan;
                use crate::storage::floats::Unsupported;
                let remaining = (reader.gateway.config.query_memory_mib << 20)
                    .saturating_sub(self.bytes.load(Relaxed))
                    .saturating_sub(5);
                let scan_res = reader.blocking_scan(
                    Scan::Window {
                        version: crate::cluster::wire::WINDOW_VERSION,
                        plan: req.clone(),
                    },
                    remaining,
                );
                scan_res.and_then(|result| {
                    let charge = result.charge as usize;
                    let count = result
                        .fold
                        .as_ref()
                        .map_or(result.rows.len(), |f| f.rows as usize);
                    let output = if result.fallback {
                        Err(Unsupported.into())
                    } else if let Some(fold) = result.fold {
                        self.check()?;
                        decode_bridge_rows(&fold.data)
                    } else {
                        distributed::merge(&req, result, || self.check())
                            .and_then(|raw| decode_bridge_rows(&raw))
                    };
                    let metrics = reader.gateway.metrics();
                    match &output {
                        Ok(_) => {
                            metrics.pushdowns.fetch_add(1, Relaxed);
                        }
                        Err(e) if e.is::<Unsupported>() => {
                            metrics.fallbacks.fetch_add(1, Relaxed);
                        }
                        Err(e) => reader.fail(e.to_string()),
                    }
                    output.map(|rows| (rows, charge + 5, count))
                })
            }
        };
        match result {
            Ok((rows, used, count)) => {
                let limit = self.snapshot.config().query_memory_mib << 20;
                let before = self.bytes.fetch_add(used, Relaxed);
                if before.saturating_add(used) > limit {
                    self.bytes.fetch_sub(used, Relaxed);
                    stats.batch_fallbacks.fetch_add(1, Relaxed);
                    return None;
                }
                self.plain_series.fetch_add(count, Relaxed);
                self.read_through.fetch_max(plan.end, Relaxed);
                self.selections.fetch_add(1, Relaxed);
                self.profile.selectors.fetch_add(1, Relaxed);
                self.profile.selected_bytes.fetch_add(used, Relaxed);
                self.profile.selected_series.fetch_add(count, Relaxed);
                stats.batch_queries.fetch_add(1, Relaxed);
                Some(Ok((rows, used, count)))
            }
            Err(_) => {
                stats.batch_fallbacks.fetch_add(1, Relaxed);
                None
            }
        }
    }

    pub(super) fn try_batch_json(
        &self,
        plan: &BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<Vec<u8>>> {
        let matrix = plan.step > 0;
        let (mut rows, _, _) = self.execute_batch_rows(plan, selector)?.ok()?;
        Some(zm_promql::encode_batch_floats_json(&mut rows, matrix))
    }

    pub(super) fn try_batch_matrix(
        &self,
        plan: &BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<BatchMatrix>> {
        let (rows, _, count) = self.execute_batch_rows(plan, selector)?.ok()?;
        Some(rows_to_series(rows).map(|series| BatchMatrix {
            series,
            series_touched: count,
        }))
    }
}
