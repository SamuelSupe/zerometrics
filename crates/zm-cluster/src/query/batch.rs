//! Distributed cluster window pushdown (`Scan::Window` RPC) and shared `Span` window evaluator.
//! Local single-node execution no longer uses `batch_direct_rows` — all local PromQL queries
//! run through the unified general-purpose physical engine (`zm-promql` + `morsel.rs`).
use super::{Context, Matcher, append_pairs};
use crate::{
    kernel::steps::{Slot, add},
    model,
};
use anyhow::{Result, ensure};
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
use windows::Function;
pub(super) use windows::Windows;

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
    /// Execute a distributed cluster `Scan::Window` RPC pushdown ONLY when `self.snapshot` is
    /// `Source::Cluster`. Returns `None` immediately for `Source::Local`!
    fn execute_cluster_window_rows(
        &self,
        plan: &BatchPlan,
        _selector: &CompiledSelector,
    ) -> Option<Result<(Vec<BatchRow>, usize, usize)>> {
        let super::Source::Cluster(reader) = &self.snapshot else {
            return None;
        };
        if !reader.gateway.config.batch_queries
            || reader.gateway.config.quotas.query_max_samples.is_some()
        {
            return None;
        }
        let req = serde_json::to_vec(plan).ok()?;
        let stats = self.snapshot.query_stats();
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
        let result = scan_res.and_then(|result| {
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
        });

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

    pub(super) fn try_cluster_window_json(
        &self,
        plan: &BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<Vec<u8>>> {
        let matrix = plan.step > 0;
        let (mut rows, _, _) = self.execute_cluster_window_rows(plan, selector)?.ok()?;
        Some(zm_promql::encode_batch_floats_json(&mut rows, matrix))
    }

    pub(super) fn try_cluster_window(
        &self,
        plan: &BatchPlan,
        selector: &CompiledSelector,
    ) -> Option<Result<BatchMatrix>> {
        let (rows, _, count) = self.execute_cluster_window_rows(plan, selector)?.ok()?;
        Some(rows_to_series(rows).map(|series| BatchMatrix {
            series,
            series_touched: count,
        }))
    }
}
