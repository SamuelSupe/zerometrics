//! Distributed cluster window pushdown (`Scan::Window` RPC) and shared `Span` window evaluator.
use super::{Context, Matcher, append_pairs, plain_fpoints, split_pair, visit_plain_bridge_rows};
use crate::cluster::wire::{Scan, WINDOW_VERSION};
use crate::kernel::steps::{Slot, add};
use crate::model;
use crate::storage::floats::Unsupported;
use anyhow::{Result, ensure};
use serde::Deserialize;
use std::sync::atomic::Ordering::Relaxed;
use zm_promql::{BatchMatrix, BatchPlan, Labels, Queryable, Series};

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
        let (mut off, grp) = (0, self.grouping.as_deref().unwrap_or(&[]));
        let keep_name = matches!(self.function, Function::LastOverTime | Function::Selector);
        for (k, v) in model::labels(key) {
            ensure!(!matches!(k, "__type__" | "__unit__"), "metadata labels");
            let (end, name) = (off + 4 + k.len() + v.len(), k == model::NAME);
            let m = grp.iter().any(|s| s == k);
            let keep =
                self.aggregate == Aggregate::Plain || if self.without { !name && !m } else { m };
            if keep && (!name || keep_name) {
                out.extend_from_slice(&key[off..end]);
            }
            off = end;
        }
        Ok(())
    }
}
struct Group(Vec<u8>, Vec<Slot>, u32, Vec<u32>);
type BatchRow = (Vec<u8>, Vec<[u64; 2]>);
pub(crate) fn decode_bridge_rows(data: &[u8]) -> Result<Vec<BatchRow>> {
    let mut rows = Vec::new();
    visit_plain_bridge_rows(data, |key, pairs| {
        let pts = pairs.iter().map(split_pair).map(|(t, b)| [t, b]).collect();
        rows.push((key.to_vec(), pts));
        Ok(true)
    })?;
    Ok(rows)
}
impl Context {
    fn execute_cluster_window_rows(&self, plan: &BatchPlan) -> Option<(Vec<BatchRow>, usize)> {
        let super::Source::Cluster(r) = &self.snapshot else {
            return None;
        };
        let cfg = &r.gateway.config;
        if !cfg.batch_queries || cfg.quotas.query_max_samples.is_some() {
            return None;
        }
        let req = serde_json::to_vec(plan).ok()?;
        let (stats, limit) = (self.snapshot.meta().1, cfg.query_memory_mib << 20);
        let used_b = self.bytes.load(Relaxed);
        let rem = limit.saturating_sub(used_b).saturating_sub(5);
        let scan = Scan::Window {
            version: WINDOW_VERSION,
            plan: req.clone(),
        };
        let res = r.blocking_scan(scan, rem).and_then(|res| {
            let n = res.rows.len();
            let count = res.fold.as_ref().map_or(n, |f| f.rows as usize);
            let used = res.charge as usize + 5;
            let out = if res.fallback {
                Err(Unsupported.into())
            } else if let Some(fold) = res.fold {
                self.check()?;
                decode_bridge_rows(&fold.data)
            } else {
                decode_bridge_rows(&distributed::merge(&req, res, || self.check())?)
            };
            let m = r.gateway.metrics();
            match &out {
                Ok(_) => _ = m.pushdowns.fetch_add(1, Relaxed),
                Err(e) if e.is::<Unsupported>() => _ = m.fallbacks.fetch_add(1, Relaxed),
                Err(e) => r.fail(e.to_string()),
            }
            out.map(|rows| (rows, used, count))
        });
        let Ok((rows, used, count)) = res else {
            stats.batch_fallbacks.fetch_add(1, Relaxed);
            return None;
        };
        let upd = |c: usize| c.checked_add(used).filter(|&n| n <= limit);
        if self.bytes.try_update(Relaxed, Relaxed, upd).is_err() {
            stats.batch_fallbacks.fetch_add(1, Relaxed);
            return None;
        }
        self.profile.selected_bytes.fetch_add(used, Relaxed);
        self.record_columnar_scan(count, plan.end, true, false);
        Some((rows, count))
    }
    pub(super) fn try_cluster_window_json(&self, p: &BatchPlan) -> Option<Result<Vec<u8>>> {
        let (mut rows, _) = self.execute_cluster_window_rows(p)?;
        Some(zm_promql::encode_batch_floats_json(&mut rows, p.step > 0))
    }
    pub(super) fn try_cluster_window(&self, p: &BatchPlan) -> Option<Result<BatchMatrix>> {
        let (rows, series_touched) = self.execute_cluster_window_rows(p)?;
        Some((|| {
            let mut series = Vec::with_capacity(rows.len());
            for (k, pts) in rows {
                let metric = Labels::from_canonical_key(&k)?;
                let floats = plain_fpoints(&pts);
                series.push(Series {
                    metric,
                    floats,
                    histograms: vec![],
                });
            }
            Ok(BatchMatrix {
                series,
                series_touched,
            })
        })())
    }
}
