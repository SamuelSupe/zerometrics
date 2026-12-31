//! Storage-backed `MorselSource` and `CatalogView` implementation over local `Snapshot`.
//!
//! Eliminates eager `Labels` materialization and `Vec<SelectedSeries>` inflation across ALL
//! PromQL expressions by:
//! 1. Matching `SeriesId`s once without reading samples or decoding labels.
//! 2. Scanning morsels through `Snapshot::float_spans` (hitting the `Blocks` page cache and
//!    columnar `Span`/`Packed` kernels) with clean per-morsel fallback to `Snapshot::query_rows`
//!    whenever a morsel contains NaN, Inf, StaleNaN, Start Timestamps, Deltas, or Native Histograms.
//! 3. Projecting/extracting ONLY requested grouping/join labels under a single catalog read lock
//!    per morsel using `Catalog`'s integer `NameId`/`ValueId` API (`series_label_value_id`,
//!    `series_label_value_ids`, `series_pairs_without`, `encode_pairs_into`, `value_str`).
use super::{Context, batch::Windows, detailed_to_series};
use crate::{
    catalog::{Matcher, NameId, ValueId},
    model::Point,
    storage::{Selected, Snapshot, floats::Unsupported},
};
use anyhow::{Result, ensure};
use hashbrown::{HashMap, HashSet};
use std::sync::atomic::Ordering::Relaxed;
use zm_promql::{
    BatchValues, CatalogView, CompiledSelector, CounterResetHint, ExtractedLabels, FPoint,
    FloatHistogram, HPoint, HistOverlay, KeyArena, Labels, MorselEval, MorselSource, MorselStats,
    SelectedSeries, WindowMorselReq, WindowOp, canonical_has_metadata_labels, is_stale_nan,
};

/// Read-only `CatalogView` over a local `Snapshot`.
/// Acquires the catalog read lock ONCE per morsel batch instead of per series.
#[derive(Clone)]
pub(super) struct LocalCatalogView {
    snapshot: Snapshot,
}

impl LocalCatalogView {
    pub(super) fn new(snapshot: Snapshot) -> Self {
        Self { snapshot }
    }
}

impl CatalogView for LocalCatalogView {
    fn name_id(&self, name: &str) -> Option<u32> {
        self.snapshot.with_catalog(|cat| cat.name_id(name))
    }

    fn project_batch(
        &self,
        ids: &[u32],
        grouping: &[String],
        without: bool,
        plain: bool,
        drop_name: bool,
        out: &mut KeyArena,
    ) -> Result<(usize, bool)> {
        let mut total_orig = 0usize;
        let mut had_meta = false;
        let mut scratch = Vec::with_capacity(128);
        self.snapshot.with_catalog(|cat| {
            let type_nid = cat.name_id("__type__");
            let unit_nid = cat.name_id("__unit__");
            let any_meta = type_nid.is_some() || unit_nid.is_some();
            let mut pairs: Vec<(NameId, ValueId)> = Vec::with_capacity(16);

            if plain {
                if !drop_name {
                    for &id in ids {
                        cat.key_into(id, &mut scratch);
                        total_orig += scratch.len();
                        if any_meta && !had_meta && canonical_has_metadata_labels(&scratch) {
                            had_meta = true;
                        }
                        out.push(&scratch);
                    }
                } else {
                    let mut meta_exclude: Vec<NameId> = Vec::with_capacity(2);
                    if let Some(n) = type_nid {
                        meta_exclude.push(n);
                    }
                    if let Some(n) = unit_nid {
                        meta_exclude.push(n);
                    }
                    for &id in ids {
                        if any_meta
                            && !had_meta
                            && (type_nid
                                .is_some_and(|n| cat.series_label_value_id(id, n).is_some())
                                || unit_nid
                                    .is_some_and(|n| cat.series_label_value_id(id, n).is_some()))
                        {
                            had_meta = true;
                        }
                        cat.series_pairs_without(id, &meta_exclude, true, &mut pairs);
                        cat.encode_pairs_into(&pairs, &mut scratch);
                        total_orig += scratch.len();
                        out.push(&scratch);
                    }
                }
            } else if without {
                let mut exclude_nids: Vec<NameId> = Vec::with_capacity(grouping.len() + 2);
                for g in grouping {
                    if let Some(nid) = cat.name_id(g)
                        && !exclude_nids.contains(&nid)
                    {
                        exclude_nids.push(nid);
                    }
                }
                if let Some(n) = type_nid
                    && !exclude_nids.contains(&n)
                {
                    exclude_nids.push(n);
                }
                if let Some(n) = unit_nid
                    && !exclude_nids.contains(&n)
                {
                    exclude_nids.push(n);
                }
                for &id in ids {
                    if any_meta
                        && !had_meta
                        && (type_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some())
                            || unit_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some()))
                    {
                        had_meta = true;
                    }
                    cat.series_pairs_without(id, &exclude_nids, true, &mut pairs);
                    cat.encode_pairs_into(&pairs, &mut scratch);
                    total_orig += scratch.len();
                    out.push(&scratch);
                }
            } else {
                let mut names: Vec<&str> = grouping.iter().map(String::as_str).collect();
                names.sort_unstable();
                names.dedup();
                if drop_name {
                    names.retain(|&n| !matches!(n, "__name__" | "__type__" | "__unit__"));
                }
                let nids: Vec<NameId> = names.iter().filter_map(|&n| cat.name_id(n)).collect();
                let mut row_vids: Vec<Option<ValueId>> = vec![None; nids.len()];
                for &id in ids {
                    if any_meta
                        && !had_meta
                        && (type_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some())
                            || unit_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some()))
                    {
                        had_meta = true;
                    }
                    pairs.clear();
                    if !nids.is_empty() {
                        cat.series_label_value_ids(id, &nids, &mut row_vids);
                        for (&nid, &vid_opt) in nids.iter().zip(&row_vids) {
                            if let Some(vid) = vid_opt {
                                pairs.push((nid, vid));
                            }
                        }
                    }
                    cat.encode_pairs_into(&pairs, &mut scratch);
                    total_orig += scratch.len();
                    out.push(&scratch);
                }
            }
        });
        Ok((total_orig, had_meta))
    }

    fn extract_labels_batch(&self, ids: &[u32], names: &[&str], out: &mut ExtractedLabels) {
        let ncols = names.len();
        out.reset(ncols, ids.len());
        if ids.is_empty() || ncols == 0 {
            return;
        }
        self.snapshot.with_catalog(|cat| {
            // Resolve label names -> compact `NameId`s ONCE per morsel.
            let mut active_cols: Vec<usize> = Vec::with_capacity(ncols);
            let mut active_nids: Vec<NameId> = Vec::with_capacity(ncols);
            for (col, &name) in names.iter().enumerate() {
                if let Some(nid) = cat.name_id(name) {
                    active_cols.push(col);
                    active_nids.push(nid);
                }
            }
            if active_nids.is_empty() {
                return;
            }
            // Deduplicate via catalog's globally interned integer `ValueId` (zero string hashing,
            // zero `memcmp`, zero UTF-8 recheck!).
            let mut vid_map: HashMap<ValueId, u32> = HashMap::with_capacity(64);
            if active_nids.len() == 1 {
                let col = active_cols[0];
                let nid = active_nids[0];
                for (row, &id) in ids.iter().enumerate() {
                    if let Some(cat_vid) = cat.series_label_value_id(id, nid) {
                        let lvid = *vid_map
                            .entry(cat_vid)
                            .or_insert_with(|| out.push_value(cat.value_str(cat_vid).as_bytes()));
                        out.set(row, col, lvid);
                    }
                }
            } else {
                let mut row_vids: Vec<Option<ValueId>> = vec![None; active_nids.len()];
                for (row, &id) in ids.iter().enumerate() {
                    cat.series_label_value_ids(id, &active_nids, &mut row_vids);
                    for (&col, &vid_opt) in active_cols.iter().zip(&row_vids) {
                        if let Some(cat_vid) = vid_opt {
                            let lvid = *vid_map.entry(cat_vid).or_insert_with(|| {
                                out.push_value(cat.value_str(cat_vid).as_bytes())
                            });
                            out.set(row, col, lvid);
                        }
                    }
                }
            }
        });
    }

    fn collect_non_counter_names(&self, ids: &[u32]) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen_vids: HashSet<ValueId> = HashSet::new();
        self.snapshot.with_catalog(|cat| {
            let Some(metric_nid) = cat.metric_name_id() else {
                return;
            };
            for &id in ids {
                if let Some(vid) = cat.series_label_value_id(id, metric_nid)
                    && seen_vids.insert(vid)
                {
                    let name = cat.value_str(vid);
                    if !name.is_empty()
                        && !name.ends_with("_total")
                        && !name.ends_with("_sum")
                        && !name.ends_with("_count")
                        && !name.ends_with("_bucket")
                    {
                        out.push(name.to_owned());
                    }
                }
            }
        });
        out
    }

    fn materialize_keys(&self, ids: &[u32], drop_name: bool, out: &mut KeyArena) -> bool {
        let mut had_meta = false;
        let mut scratch = Vec::with_capacity(128);
        self.snapshot.with_catalog(|cat| {
            let type_nid = cat.name_id("__type__");
            let unit_nid = cat.name_id("__unit__");
            let any_meta = type_nid.is_some() || unit_nid.is_some();
            if drop_name {
                let mut meta_exclude: Vec<NameId> = Vec::with_capacity(2);
                if let Some(n) = type_nid {
                    meta_exclude.push(n);
                }
                if let Some(n) = unit_nid {
                    meta_exclude.push(n);
                }
                let mut pairs: Vec<(NameId, ValueId)> = Vec::with_capacity(16);
                for &id in ids {
                    if any_meta
                        && !had_meta
                        && (type_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some())
                            || unit_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some()))
                    {
                        had_meta = true;
                    }
                    cat.series_pairs_without(id, &meta_exclude, true, &mut pairs);
                    cat.encode_pairs_into(&pairs, &mut scratch);
                    out.push(&scratch);
                }
            } else {
                for &id in ids {
                    cat.key_into(id, &mut scratch);
                    if any_meta && !had_meta && canonical_has_metadata_labels(&scratch) {
                        had_meta = true;
                    }
                    out.push(&scratch);
                }
            }
        });
        had_meta
    }

    fn canonical_key(&self, id: u32, drop_name: bool, out: &mut Vec<u8>) {
        self.snapshot.with_catalog(|cat| {
            if drop_name {
                let mut meta_exclude: Vec<NameId> = Vec::with_capacity(2);
                if let Some(n) = cat.name_id("__type__") {
                    meta_exclude.push(n);
                }
                if let Some(n) = cat.name_id("__unit__") {
                    meta_exclude.push(n);
                }
                let mut pairs: Vec<(NameId, ValueId)> = Vec::with_capacity(16);
                cat.series_pairs_without(id, &meta_exclude, true, &mut pairs);
                cat.encode_pairs_into(&pairs, out);
            } else {
                cat.key_into(id, out);
            }
        });
    }

    fn label_of(&self, id: u32, name: &str) -> String {
        self.snapshot.with_catalog(|cat| {
            cat.name_id(name)
                .and_then(|nid| cat.series_label_value_id(id, nid))
                .map(|vid| cat.value_str(vid).to_owned())
                .unwrap_or_default()
        })
    }

    fn catalog_has_metadata_labels(&self) -> bool {
        self.snapshot.with_catalog(|cat| {
            cat.label_value_count("__type__") > 0 || cat.label_value_count("__unit__") > 0
        })
    }

    fn has_any_metadata_labels(&self, ids: &[u32]) -> bool {
        if ids.is_empty() {
            return false;
        }
        self.snapshot.with_catalog(|cat| {
            let type_nid = cat.name_id("__type__");
            let unit_nid = cat.name_id("__unit__");
            if type_nid.is_none() && unit_nid.is_none() {
                return false;
            }
            for &id in ids {
                if type_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some())
                    || unit_nid.is_some_and(|n| cat.series_label_value_id(id, n).is_some())
                {
                    return true;
                }
            }
            false
        })
    }
}

/// Streaming storage-backed `MorselSource` for a single matched `VectorSelector`.
pub(super) struct LocalMorselSource<'a> {
    ctx: &'a Context,
    snapshot: &'a Snapshot,
    catalog: &'a LocalCatalogView,
    selector: CompiledSelector,
    matchers: Vec<Matcher>,
    ids: Vec<u32>,
    exact_metric_name: Option<String>,
    has_derived: bool,
}

impl<'a> LocalMorselSource<'a> {
    pub(super) fn open(
        ctx: &'a Context,
        snapshot: &'a Snapshot,
        catalog: &'a LocalCatalogView,
        selector: &CompiledSelector,
        hi: i64,
    ) -> Result<Self> {
        ctx.check()?;
        #[cfg(feature = "fault-injection")]
        if let Some(path) = std::env::var_os("ZM_TEST_QUERY_GATE") {
            let gate = std::path::Path::new(&path);
            if gate.exists() {
                std::fs::write(gate.with_extension("started"), [])?;
                while gate.exists() {
                    ctx.check()?;
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                ctx.check()?;
            }
        }
        ctx.read_through.fetch_max(hi, Relaxed);

        let matchers: Vec<Matcher> = selector
            .matchers
            .iter()
            .map(|m| Matcher {
                name: m.name.clone(),
                op: m.op,
                value: m.value.clone(),
            })
            .collect();
        let config = snapshot.config();
        let ids = snapshot.try_matching(
            &matchers,
            config.query_max_series,
            |i, v| selector.matches(i, v),
            || ctx.check(),
        )?;

        // Check if selector constrains `__name__` to a single exact metric name.
        let mut exact_name: Option<String> = None;
        let mut name_matchers = 0usize;
        for m in &selector.matchers {
            if m.name == crate::model::NAME {
                name_matchers += 1;
                if m.op == 0 && !m.value.is_empty() {
                    exact_name = Some(m.value.clone());
                } else {
                    exact_name = None;
                }
            }
        }
        if name_matchers != 1 {
            exact_name = None;
        }

        let has_derived = !config.tiers.is_empty();
        Ok(Self {
            ctx,
            snapshot,
            catalog,
            selector: selector.clone(),
            matchers,
            ids,
            exact_metric_name: exact_name,
            has_derived,
        })
    }

    fn charge_bytes(&self, used: usize) -> Result<()> {
        let limit = self.snapshot.config().query_memory_mib << 20;
        let before = self.ctx.bytes.fetch_add(used, Relaxed);
        self.ctx.profile.selected_bytes.fetch_add(used, Relaxed);
        ensure!(
            before.saturating_add(used) <= limit,
            crate::storage::SelectionLimit::Memory
        );
        Ok(())
    }

    fn remaining_budget(&self) -> usize {
        let limit = self.snapshot.config().query_memory_mib << 20;
        limit.saturating_sub(self.ctx.bytes.load(Relaxed))
    }

    /// Try evaluating a morsel using `Snapshot::float_spans` (hits `Blocks` page cache +
    /// columnar `Span`/`Packed` leaves!). Returns `Ok(None)` on `Unsupported` so the caller
    /// seamlessly runs detailed `query_rows` for THIS morsel only!
    fn try_eval_morsel_spans(
        &self,
        morsel_ids: &[u32],
        req: &WindowMorselReq,
    ) -> Result<Option<MorselEval>> {
        let cfg = self.snapshot.config();
        if !cfg.batch_queries
            || cfg.quotas.query_max_samples.is_some()
            || req.use_start_timestamps
            || req.anchored
            || req.smoothed
            || req.pinned_ts.is_some()
            || req.collect_stats
            || !req.op.supports_span()
            || req.grid.count > 11_001
        {
            return Ok(None);
        }
        let window = match req.op {
            WindowOp::VectorSelector { lookback_ms } => lookback_ms,
            _ => req.window_ms,
        };
        let Some(adj_start) = req.grid.start_ms.checked_sub(req.offset_ms) else {
            return Ok(None);
        };
        let Some(adj_end) = req.grid.end_ms.checked_sub(req.offset_ms) else {
            return Ok(None);
        };
        if window <= 0
            || adj_start < 0
            || adj_end < adj_start
            || adj_end >= i64::MAX - req.grid.step_ms
        {
            return Ok(None);
        }
        let Some(lo) = adj_start.checked_sub(window).and_then(|v| v.checked_add(1)) else {
            return Ok(None);
        };

        let mut win_eval = match Windows::from_morsel_req(req) {
            Ok(w) => w,
            Err(e) if e.is::<Unsupported>() => return Ok(None),
            Err(_) => return Ok(None),
        };

        let rem_start = self.remaining_budget();
        let mut rem = rem_start;
        let spans = match self
            .snapshot
            .float_spans(morsel_ids, lo, adj_end, &mut rem, || self.ctx.check())
        {
            Ok(s) => s,
            Err(e) if e.is::<Unsupported>() => return Ok(None),
            Err(e) => return Err(e),
        };
        let read_bytes = rem_start - rem;

        let steps = req.grid.count;
        let mut active_ids = Vec::with_capacity(morsel_ids.len());
        let mut all_dense = true;
        let mut dense_vals: Vec<f64> = Vec::new();
        let mut csr_offsets: Vec<u32> = Vec::new();
        let mut csr_steps: Vec<u32> = Vec::new();
        let mut csr_vals: Vec<f64> = Vec::new();
        let mut tmp_steps: Vec<u32> = Vec::new();
        let mut tmp_vals: Vec<f64> = Vec::new();
        let mut all_safe = true;
        let mut total_pts = 0usize;
        let mut max_win = 0usize;

        for (i, (&id, span_opt)) in morsel_ids.iter().zip(&spans).enumerate() {
            if i % 32 == 0 {
                self.ctx.check()?;
            }
            let Some(span) = span_opt else {
                continue;
            };
            max_win = max_win.max(span.len());
            let dense_row = win_eval.prepare_span(span);

            if all_dense && dense_row {
                if dense_vals.is_empty() {
                    dense_vals.reserve(morsel_ids.len().saturating_mul(steps).min(512_000));
                }
                let start_len = dense_vals.len();
                match win_eval.eval_prepared_with(
                    span,
                    || self.ctx.check(),
                    |_sidx, v| {
                        if !v.is_finite() || v.abs() >= 1e290 {
                            all_safe = false;
                        }
                        dense_vals.push(v);
                    },
                ) {
                    Ok(()) => {
                        let emitted = dense_vals.len() - start_len;
                        debug_assert_eq!(emitted, steps);
                        total_pts += emitted;
                        active_ids.push(id);
                    }
                    Err(e) if e.is::<Unsupported>() => return Ok(None),
                    Err(e) => return Err(e),
                }
            } else if all_dense {
                // First potentially sparse span: collect into reused scratch so inactive spans
                // don't needlessly force CSR conversion.
                tmp_steps.clear();
                tmp_vals.clear();
                match win_eval.eval_prepared_with(
                    span,
                    || self.ctx.check(),
                    |sidx, v| {
                        if !v.is_finite() || v.abs() >= 1e290 {
                            all_safe = false;
                        }
                        tmp_steps.push(sidx as u32);
                        tmp_vals.push(v);
                    },
                ) {
                    Ok(()) => {
                        if tmp_vals.is_empty() {
                            continue;
                        }
                        if tmp_vals.len() == steps {
                            // Emitted every step in order — stay in zero-overhead Dense mode!
                            if dense_vals.is_empty() {
                                dense_vals
                                    .reserve(morsel_ids.len().saturating_mul(steps).min(512_000));
                            }
                            dense_vals.extend_from_slice(&tmp_vals);
                            total_pts += steps;
                            active_ids.push(id);
                        } else {
                            // Promote prior dense rows into flat CSR ONCE, then append this series.
                            let prior_series = active_ids.len();
                            let prior_pts = dense_vals.len();
                            csr_offsets.reserve(morsel_ids.len() + 1);
                            csr_offsets.push(0);
                            csr_steps.reserve(prior_pts + tmp_steps.len());
                            csr_vals.reserve(prior_pts + tmp_vals.len());
                            for si in 0..prior_series {
                                for s in 0..steps {
                                    csr_steps.push(s as u32);
                                }
                                let base = si * steps;
                                csr_vals.extend_from_slice(&dense_vals[base..base + steps]);
                                csr_offsets.push(csr_vals.len() as u32);
                            }
                            dense_vals = Vec::new();
                            all_dense = false;
                            csr_steps.extend_from_slice(&tmp_steps);
                            csr_vals.extend_from_slice(&tmp_vals);
                            csr_offsets.push(csr_vals.len() as u32);
                            total_pts += tmp_vals.len();
                            active_ids.push(id);
                        }
                    }
                    Err(e) if e.is::<Unsupported>() => return Ok(None),
                    Err(e) => return Err(e),
                }
            } else {
                // Already in flat CSR mode: write active `(sidx, v)` directly — ZERO alloc/copy!
                let start_len = csr_vals.len();
                match win_eval.eval_prepared_with(
                    span,
                    || self.ctx.check(),
                    |sidx, v| {
                        if !v.is_finite() || v.abs() >= 1e290 {
                            all_safe = false;
                        }
                        csr_steps.push(sidx as u32);
                        csr_vals.push(v);
                    },
                ) {
                    Ok(()) => {
                        let emitted = csr_vals.len() - start_len;
                        if emitted > 0 {
                            csr_offsets.push(csr_vals.len() as u32);
                            total_pts += emitted;
                            active_ids.push(id);
                        }
                    }
                    Err(e) if e.is::<Unsupported>() => return Ok(None),
                    Err(e) => return Err(e),
                }
            }
        }

        // Charge read bytes + compact key overhead against `query_memory_mib`.
        let key_est = active_ids.len().saturating_mul(24);
        self.charge_bytes(read_bytes.saturating_add(key_est))?;

        let values = if active_ids.is_empty() {
            BatchValues::empty_dense(steps)
        } else if all_dense {
            BatchValues::Dense {
                vals: dense_vals,
                present: Vec::new(),
                steps,
            }
        } else {
            BatchValues::Sparse {
                offsets: csr_offsets,
                step_idx: csr_steps,
                vals: csr_vals,
            }
        };
        Ok(Some(MorselEval {
            active_ids,
            values,
            histograms: None,
            all_safe_finite: all_safe,
            annotations: zm_promql::value::Annotations::default(),
            stats: MorselStats {
                total_queryable: total_pts,
                samples_read: total_pts,
                max_win_samples: max_win,
                used_float_spans: true,
                fell_back: false,
            },
        }))
    }

    /// Detailed morsel evaluation via `Snapshot::query_rows` (handles NaN, Inf, StaleNaN,
    /// Start Timestamps, Native Histograms, Deltas, `anchored`, `smoothed`, `@`, `stats` —
    /// STILL without eagerly allocating `Labels`!).
    fn eval_morsel_detailed(
        &self,
        morsel_ids: &[u32],
        req: &WindowMorselReq,
        fell_back: bool,
    ) -> Result<MorselEval> {
        let grid = req.grid;
        let steps = grid.count;
        let s_first = req.pinned_ts.unwrap_or(grid.start_ms);
        let s_last = req.pinned_ts.unwrap_or(grid.end_ms);
        let (lo, hi) = if matches!(req.op, WindowOp::VectorSelector { .. }) {
            let lo = s_first
                .saturating_sub(req.offset_ms)
                .saturating_sub(req.lookback_ms)
                .saturating_add(1);
            let hi = if req.smoothed {
                s_last
                    .saturating_sub(req.offset_ms)
                    .saturating_add(req.lookback_ms)
            } else {
                s_last.saturating_sub(req.offset_ms)
            };
            (lo, hi)
        } else {
            let lb = if req.anchored || req.smoothed {
                req.lookback_ms
            } else {
                0
            };
            let lo = s_first
                .saturating_sub(req.offset_ms)
                .saturating_sub(req.window_ms)
                .saturating_sub(lb);
            let hi = if req.smoothed {
                s_last
                    .saturating_sub(req.offset_ms)
                    .saturating_add(req.lookback_ms)
            } else {
                s_last.saturating_sub(req.offset_ms)
            };
            (lo, hi)
        };

        let budget = self.remaining_budget();
        let rows = self
            .snapshot
            .query_rows(morsel_ids, lo, hi, budget, || self.ctx.check())?;

        // Fetch previous histograms ONLY for series in this morsel that actually contain histograms.
        let hist_ids: Vec<u32> = morsel_ids
            .iter()
            .zip(&rows)
            .filter_map(|(&id, row)| row.histogram().then_some(id))
            .collect();
        let mut previous = if hist_ids.is_empty() {
            Vec::new().into_iter()
        } else {
            self.snapshot.histogram_previous(&hist_ids, lo)?.into_iter()
        };

        let mut active_ids = Vec::with_capacity(morsel_ids.len());
        let mut out_rows: Vec<Vec<(u32, f64)>> = Vec::with_capacity(morsel_ids.len());
        let mut out_hists: HistOverlay = Vec::new();
        let mut annos = zm_promql::value::Annotations::default();
        let mut total_pts = 0usize;
        let mut total_queryable = 0usize;
        let mut samples_read = 0usize;
        let mut max_win = 0usize;
        let mut all_safe = true;
        let mut charged = 0usize;

        let mut fpts_buf: Vec<FPoint> = Vec::new();
        let mut clean_buf: Vec<FPoint> = Vec::new();
        let mut scratch = zm_promql::functions::BorrowedRangeScratch::default();
        let monotonic = req.pinned_ts.is_none() && !req.anchored && !req.smoothed;
        let is_selector = matches!(req.op, WindowOp::VectorSelector { .. });

        for (i, (&id, row)) in morsel_ids.iter().zip(rows).enumerate() {
            if i % 32 == 0 {
                self.ctx.check()?;
            }
            let prior = if row.histogram() {
                previous.next().flatten()
            } else {
                None
            };
            match row {
                Selected::Plain(pairs) if !pairs.is_empty() => {
                    charged += 24 + pairs.len() * 16;
                    fpts_buf.clear();
                    fpts_buf.reserve(pairs.len());
                    for [ts, bits] in pairs {
                        fpts_buf.push(FPoint {
                            ts: ts as i64,
                            val: f64::from_bits(bits),
                            st: 0,
                        });
                    }
                    let mut s_pts = Vec::with_capacity(steps.min(256));
                    eval_pure_float_series(
                        &fpts_buf,
                        &mut clean_buf,
                        req,
                        id,
                        self.exact_metric_name.as_deref(),
                        self.catalog,
                        monotonic,
                        is_selector,
                        &mut scratch,
                        &mut s_pts,
                        &mut total_queryable,
                        &mut samples_read,
                        &mut max_win,
                        &mut annos,
                    );
                    if !s_pts.is_empty() {
                        for &(_, v) in &s_pts {
                            if !v.is_finite() || v.abs() >= 1e290 {
                                all_safe = false;
                            }
                        }
                        total_pts += s_pts.len();
                        active_ids.push(id);
                        out_rows.push(s_pts);
                    }
                }
                Selected::Detailed(points) if !points.is_empty() => {
                    charged += 24 + points.iter().map(|p| 16 + p.detail.len()).sum::<usize>();
                    let (floats, histograms) = decode_detailed_points(&points, prior.as_ref())?;
                    if histograms.is_empty() {
                        let mut s_pts = Vec::with_capacity(steps.min(256));
                        eval_pure_float_series(
                            &floats,
                            &mut clean_buf,
                            req,
                            id,
                            self.exact_metric_name.as_deref(),
                            self.catalog,
                            monotonic,
                            is_selector,
                            &mut scratch,
                            &mut s_pts,
                            &mut total_queryable,
                            &mut samples_read,
                            &mut max_win,
                            &mut annos,
                        );
                        if !s_pts.is_empty() {
                            for &(_, v) in &s_pts {
                                if !v.is_finite() || v.abs() >= 1e290 {
                                    all_safe = false;
                                }
                            }
                            total_pts += s_pts.len();
                            active_ids.push(id);
                            out_rows.push(s_pts);
                        }
                    } else {
                        // Series has Native Histograms: evaluate exact histogram + mixed semantics!
                        let mut key_buf = Vec::new();
                        self.catalog.canonical_key(id, false, &mut key_buf);
                        let metric = Labels::from_canonical_key(&key_buf)?;
                        let (s_floats, s_hists) = eval_mixed_hist_series(
                            &metric,
                            &floats,
                            &histograms,
                            req,
                            &mut total_queryable,
                            &mut samples_read,
                            &mut max_win,
                            &mut annos,
                        )?;
                        if !s_floats.is_empty() || !s_hists.is_empty() {
                            for &(_, v) in &s_floats {
                                if !v.is_finite() || v.abs() >= 1e290 {
                                    all_safe = false;
                                }
                            }
                            total_pts += s_floats.len();
                            let si = active_ids.len();
                            active_ids.push(id);
                            out_rows.push(s_floats);
                            if !s_hists.is_empty() {
                                out_hists.push((si, s_hists));
                            }
                        }
                    }
                }
                _ => continue,
            }
        }

        self.charge_bytes(charged)?;
        let values = pack_morsel_values(steps, &out_rows, total_pts);
        Ok(MorselEval {
            active_ids,
            values,
            histograms: (!out_hists.is_empty()).then_some(out_hists),
            all_safe_finite: all_safe,
            annotations: annos,
            stats: MorselStats {
                total_queryable,
                samples_read,
                max_win_samples: max_win,
                used_float_spans: false,
                fell_back,
            },
        })
    }
}

impl MorselSource for LocalMorselSource<'_> {
    fn total_series(&self) -> usize {
        self.ids.len()
    }

    fn has_derived(&self) -> bool {
        self.has_derived
    }

    fn exact_single_metric_name(&self) -> Option<&str> {
        self.exact_metric_name.as_deref()
    }

    fn eval_window_morsel(
        &self,
        series_range: std::ops::Range<usize>,
        req: &WindowMorselReq,
    ) -> Result<MorselEval> {
        self.ctx.check()?;
        let morsel_ids = &self.ids[series_range];
        if morsel_ids.is_empty() {
            return Ok(MorselEval {
                active_ids: Vec::new(),
                values: BatchValues::empty_dense(req.grid.count),
                histograms: None,
                all_safe_finite: true,
                annotations: zm_promql::value::Annotations::default(),
                stats: MorselStats::default(),
            });
        }
        let tried_spans = self.snapshot.config().batch_queries
            && self.snapshot.config().quotas.query_max_samples.is_none()
            && !req.use_start_timestamps
            && !req.anchored
            && !req.smoothed
            && req.pinned_ts.is_none()
            && !req.collect_stats
            && req.op.supports_span()
            && req.grid.count <= 11_001;

        if tried_spans && let Some(ev) = self.try_eval_morsel_spans(morsel_ids, req)? {
            return Ok(ev);
        }
        self.eval_morsel_detailed(morsel_ids, req, tried_spans)
    }

    fn catalog(&self) -> &dyn CatalogView {
        self.catalog
    }

    fn derived_series(&self, lo_ms: i64, hi_ms: i64) -> Result<Vec<SelectedSeries>> {
        if !self.has_derived {
            return Ok(Vec::new());
        }
        let extra = self.snapshot.derived(
            &self.matchers,
            lo_ms,
            hi_ms,
            self.remaining_budget(),
            |i, v| self.selector.matches(i, v),
            || self.ctx.check(),
        )?;
        let mut out = Vec::with_capacity(extra.len());
        let mut charged = 0usize;
        for (key, points) in extra {
            charged += 12 + key.len() + points.iter().map(|p| 16 + p.detail.len()).sum::<usize>();
            let metric = Labels::from_canonical_key(&key)?;
            out.push(detailed_to_series(metric, &points, None)?);
        }
        if charged > 0 {
            self.charge_bytes(charged)?;
        }
        Ok(out)
    }
}

fn pack_morsel_values(steps: usize, rows: &[Vec<(u32, f64)>], total_pts: usize) -> BatchValues {
    let n = rows.len();
    if n == 0 {
        return BatchValues::empty_dense(steps);
    }
    if steps == 1 && total_pts == n {
        let mut vals = Vec::with_capacity(n);
        for r in rows {
            vals.push(r[0].1);
        }
        return BatchValues::Dense {
            vals,
            present: Vec::new(),
            steps: 1,
        };
    }
    let dense_slots = n.saturating_mul(steps);
    let use_dense =
        dense_slots <= 512_000 && total_pts.saturating_mul(3) >= dense_slots.saturating_mul(2);
    if use_dense {
        let mut vals = vec![0.0f64; dense_slots];
        let all_present = total_pts == dense_slots;
        let mut present = if all_present {
            Vec::new()
        } else {
            vec![0u64; dense_slots.div_ceil(64)]
        };
        for (si, r) in rows.iter().enumerate() {
            let base = si * steps;
            for &(sidx, v) in r {
                let idx = base + sidx as usize;
                vals[idx] = v;
                if !all_present {
                    present[idx >> 6] |= 1u64 << (idx & 63);
                }
            }
        }
        BatchValues::Dense {
            vals,
            present,
            steps,
        }
    } else {
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let mut step_idx = Vec::with_capacity(total_pts);
        let mut vals = Vec::with_capacity(total_pts);
        for r in rows {
            for &(sidx, v) in r {
                step_idx.push(sidx);
                vals.push(v);
            }
            offsets.push(step_idx.len() as u32);
        }
        BatchValues::Sparse {
            offsets,
            step_idx,
            vals,
        }
    }
}

fn decode_detailed_points(
    points: &[Point],
    prior: Option<&Point>,
) -> Result<(Vec<FPoint>, Vec<HPoint>)> {
    let mut floats = Vec::new();
    let mut histograms = Vec::new();
    let mut prev_hist: Option<(FloatHistogram, bool)> = prior
        .and_then(|p| p.as_ref().histogram())
        .filter(|b| !b.is_empty())
        .map(FloatHistogram::from_proto_bytes)
        .transpose()?;
    let mut last_hist_idx: isize = -1;

    for (idx, p) in points.iter().enumerate() {
        let s = p.as_ref();
        let st = (s.start_ns() / 1_000_000) as i64;
        if let Some(hbytes) = s.histogram()
            && !hbytes.is_empty()
        {
            let (mut h, is_float) = FloatHistogram::from_proto_bytes(hbytes)?;
            let mut reset_from_prior = false;
            if h.counter_reset_hint != CounterResetHint::GaugeType {
                let continuous = idx as isize == last_hist_idx + 1
                    && prev_hist.as_ref().is_some_and(|(ph, pf)| {
                        ph.counter_reset_hint != CounterResetHint::GaugeType
                            && *pf == is_float
                            && !ph.is_stale()
                            && !h.is_stale()
                    });
                let explicit_reset = h.counter_reset_hint == CounterResetHint::CounterReset;
                h.counter_reset_hint = CounterResetHint::Unknown;
                if continuous && let Some((ph, _)) = &prev_hist {
                    if !explicit_reset && !h.detect_reset(ph) {
                        h.counter_reset_hint = CounterResetHint::NotCounterReset;
                    } else {
                        reset_from_prior = true;
                    }
                }
            }
            prev_hist = Some((h.clone(), is_float));
            last_hist_idx = idx as isize;
            histograms.push(HPoint {
                ts: p.ts,
                hist: h,
                st,
                reset_from_prior,
            });
        } else {
            floats.push(FPoint {
                ts: p.ts,
                val: f64::from_bits(p.bits),
                st,
            });
        }
    }
    Ok((floats, histograms))
}

#[allow(clippy::too_many_arguments)]
fn eval_pure_float_series(
    raw: &[FPoint],
    clean_buf: &mut Vec<FPoint>,
    req: &WindowMorselReq,
    series_id: u32,
    exact_metric_name: Option<&str>,
    catalog: &LocalCatalogView,
    monotonic: bool,
    is_selector: bool,
    scratch: &mut zm_promql::functions::BorrowedRangeScratch,
    out: &mut Vec<(u32, f64)>,
    total_queryable: &mut usize,
    samples_read: &mut usize,
    max_win: &mut usize,
    annos: &mut zm_promql::value::Annotations,
) {
    let grid = req.grid;
    if is_selector {
        let n = raw.len();
        let mut hi = 0usize;
        if req.smoothed {
            for step in 0..grid.count {
                let eval_ts = req
                    .pinned_ts
                    .unwrap_or_else(|| grid.ts(step))
                    .saturating_sub(req.offset_ms);
                let lo_ts = eval_ts.saturating_sub(req.lookback_ms);
                let hi_lb = eval_ts.saturating_add(req.lookback_ms);
                clean_buf.clear();
                clean_buf.extend(
                    raw.iter()
                        .copied()
                        .filter(|p| p.ts > lo_ts && p.ts <= hi_lb && !is_stale_nan(p.val)),
                );
                if clean_buf.is_empty() {
                    continue;
                }
                let i = clean_buf.partition_point(|p| p.ts < eval_ts);
                let v_opt = if i < clean_buf.len() && clean_buf[i].ts == eval_ts {
                    Some(clean_buf[i].val)
                } else if i > 0 && i < clean_buf.len() {
                    let p1 = clean_buf[i - 1];
                    let p2 = clean_buf[i];
                    Some(
                        p1.val
                            + (p2.val - p1.val) * ((eval_ts - p1.ts) as f64)
                                / ((p2.ts - p1.ts) as f64),
                    )
                } else if i > 0 {
                    Some(clean_buf[i - 1].val)
                } else {
                    None
                };
                if let Some(v) = v_opt {
                    *total_queryable += 1;
                    *samples_read += 1;
                    *max_win = (*max_win).max(1);
                    out.push((step as u32, v));
                }
            }
            return;
        }
        for step in 0..grid.count {
            let eval_ts = req
                .pinned_ts
                .unwrap_or_else(|| grid.ts(step))
                .saturating_sub(req.offset_ms);
            let lo_ts = eval_ts.saturating_sub(req.lookback_ms);
            let idx = if monotonic {
                while hi < n && raw[hi].ts <= eval_ts {
                    hi += 1;
                }
                hi
            } else {
                raw.partition_point(|p| p.ts <= eval_ts)
            };
            if idx > 0 {
                let fp = raw[idx - 1];
                if fp.ts > lo_ts && !is_stale_nan(fp.val) {
                    *total_queryable += 1;
                    *samples_read += 1;
                    *max_win = (*max_win).max(1);
                    out.push((step as u32, fp.val));
                }
            }
        }
        return;
    }

    // Matrix window function over pure-float series.
    let has_stale = raw.iter().any(|p| is_stale_nan(p.val));
    let pre_filtered = !has_stale || (!req.anchored && !req.smoothed);
    let clean: &[FPoint] = if !has_stale {
        raw
    } else if pre_filtered {
        clean_buf.clear();
        clean_buf.extend(raw.iter().copied().filter(|p| !is_stale_nan(p.val)));
        clean_buf.as_slice()
    } else {
        raw
    };
    let n = clean.len();
    let mut stale_tmp: Vec<FPoint> = Vec::new();
    let mut warned_counter = false;
    let mut owned_mname: Option<String> = None;
    let mut f_lo = 0usize;
    let mut f_hi = 0usize;

    for step in 0..grid.count {
        let ts = grid.ts(step);
        let eval_ts = req.pinned_ts.unwrap_or(ts).saturating_sub(req.offset_ms);
        let range_start = eval_ts.saturating_sub(req.window_ms);
        let slice: &[FPoint] = if monotonic {
            while f_lo < n && clean[f_lo].ts <= range_start {
                f_lo += 1;
            }
            if f_hi < f_lo {
                f_hi = f_lo;
            }
            while f_hi < n && clean[f_hi].ts <= eval_ts {
                f_hi += 1;
            }
            &clean[f_lo..f_hi]
        } else {
            let (lo, hi) = if req.anchored || req.smoothed {
                let anchor_min = range_start.saturating_sub(req.lookback_ms);
                let min_idx = clean.partition_point(|p| p.ts <= anchor_min);
                let first = clean
                    .partition_point(|p| p.ts <= range_start)
                    .saturating_sub(1)
                    .max(min_idx);
                let last = if req.smoothed {
                    let smooth_max = eval_ts.saturating_add(req.lookback_ms);
                    let max_idx = clean.partition_point(|p| p.ts <= smooth_max);
                    let pos = clean.partition_point(|p| p.ts < eval_ts);
                    (pos + 1).min(max_idx)
                } else {
                    clean.partition_point(|p| p.ts <= eval_ts)
                };
                (first.min(last), last)
            } else {
                let first = clean.partition_point(|p| p.ts <= range_start);
                let last = clean.partition_point(|p| p.ts <= eval_ts);
                (first, last)
            };
            if pre_filtered {
                &clean[lo..hi]
            } else {
                stale_tmp.clear();
                stale_tmp.extend(
                    clean[lo..hi]
                        .iter()
                        .copied()
                        .filter(|p| !is_stale_nan(p.val)),
                );
                &stale_tmp
            }
        };
        let win_samples = slice.len();
        if win_samples == 0 {
            continue;
        }
        *max_win = (*max_win).max(win_samples);
        *total_queryable += win_samples;
        if step == 0 || req.pinned_ts.is_none() {
            if step == 0 {
                *samples_read += win_samples;
            } else {
                let cutoff = eval_ts.saturating_sub(grid.step_ms);
                let f_start = slice.partition_point(|p| p.ts <= cutoff);
                *samples_read += slice.len() - f_start;
            }
        }
        let mname: &str = if let Some(exact) = exact_metric_name {
            exact
        } else if req.op.is_counter_rate() || req.use_start_timestamps {
            owned_mname
                .get_or_insert_with(|| catalog.label_of(series_id, crate::model::NAME))
                .as_str()
        } else {
            ""
        };
        if let Some(v) = zm_promql::functions::eval_window_float_slice(
            req.op,
            slice,
            mname,
            req.arg_pos,
            req.param_pos,
            ts,
            range_start,
            eval_ts,
            req.lookback_ms,
            req.anchored,
            req.smoothed,
            req.use_start_timestamps,
            &mut warned_counter,
            scratch,
            annos,
        ) {
            out.push((step as u32, v));
        }
    }
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
fn eval_mixed_hist_series(
    metric: &Labels,
    floats: &[FPoint],
    histograms: &[HPoint],
    req: &WindowMorselReq,
    total_queryable: &mut usize,
    samples_read: &mut usize,
    max_win: &mut usize,
    annos: &mut zm_promql::value::Annotations,
) -> Result<(Vec<(u32, f64)>, Vec<(u32, HPoint)>)> {
    let grid = req.grid;
    let mut f_out = Vec::new();
    let mut h_out = Vec::new();

    if matches!(req.op, WindowOp::VectorSelector { .. }) {
        for step in 0..grid.count {
            let ts = grid.ts(step);
            let eval_ts = req.pinned_ts.unwrap_or(ts).saturating_sub(req.offset_ms);
            let lo = eval_ts.saturating_sub(req.lookback_ms);
            if req.smoothed {
                let hi_lb = eval_ts.saturating_add(req.lookback_ms);
                let f_in: Vec<FPoint> = floats
                    .iter()
                    .copied()
                    .filter(|p| p.ts > lo && p.ts <= hi_lb && !is_stale_nan(p.val))
                    .collect();
                let h_in: Vec<&HPoint> = histograms
                    .iter()
                    .filter(|p| p.ts > lo && p.ts <= hi_lb && !p.hist.is_stale())
                    .collect();
                if !f_in.is_empty() && !h_in.is_empty() {
                    let mname = metric.get("__name__");
                    annos.warn_at(
                        format!(
                            "PromQL warning: encountered a mix of histograms and floats for metric name {}",
                            zm_promql::value::go_quote_bytes(mname.as_bytes())
                        ),
                        req.arg_pos,
                    );
                    continue;
                }
                if !h_in.is_empty() {
                    let i = h_in.partition_point(|p| p.ts < eval_ts);
                    let h_opt = if i < h_in.len() && h_in[i].ts == eval_ts {
                        Some(h_in[i].hist.clone())
                    } else if i > 0 && i < h_in.len() {
                        let prev = h_in[i - 1];
                        let next = h_in[i];
                        if prev.hist.is_custom() != next.hist.is_custom() {
                            let mname = metric.get("__name__");
                            annos.warn_at(
                                format!(
                                    "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {}",
                                    zm_promql::value::go_quote_bytes(mname.as_bytes())
                                ),
                                req.arg_pos,
                            );
                            None
                        } else {
                            let is_counter = prev.hist.counter_reset_hint
                                != CounterResetHint::GaugeType
                                || next.hist.counter_reset_hint != CounterResetHint::GaugeType;
                            zm_promql::functions::interpolate_histograms_pub(
                                &prev.hist, prev.ts, &next.hist, next.ts, eval_ts, is_counter,
                            )
                            .ok()
                            .map(|mut h| {
                                h.counter_reset_hint = CounterResetHint::Unknown;
                                h
                            })
                        }
                    } else if i > 0 {
                        let mut h = h_in[i - 1].hist.clone();
                        h.counter_reset_hint = CounterResetHint::Unknown;
                        Some(h)
                    } else {
                        None
                    };
                    if let Some(h) = h_opt {
                        let sz = h.sample_size();
                        *total_queryable += sz;
                        *samples_read += sz;
                        *max_win = (*max_win).max(sz);
                        h_out.push((
                            step as u32,
                            HPoint {
                                ts,
                                hist: h,
                                st: 0,
                                reset_from_prior: false,
                            },
                        ));
                    }
                } else if !f_in.is_empty() {
                    let i = f_in.partition_point(|p| p.ts < eval_ts);
                    let v_opt = if i < f_in.len() && f_in[i].ts == eval_ts {
                        Some(f_in[i].val)
                    } else if i > 0 && i < f_in.len() {
                        let p1 = f_in[i - 1];
                        let p2 = f_in[i];
                        Some(
                            p1.val
                                + (p2.val - p1.val) * ((eval_ts - p1.ts) as f64)
                                    / ((p2.ts - p1.ts) as f64),
                        )
                    } else if i > 0 {
                        Some(f_in[i - 1].val)
                    } else {
                        None
                    };
                    if let Some(v) = v_opt {
                        *total_queryable += 1;
                        *samples_read += 1;
                        *max_win = (*max_win).max(1);
                        f_out.push((step as u32, v));
                    }
                }
                continue;
            }
            let f_idx = floats.partition_point(|p| p.ts <= eval_ts);
            let f_cand = (f_idx > 0).then(|| floats[f_idx - 1]).filter(|p| p.ts > lo);
            let h_idx = histograms.partition_point(|p| p.ts <= eval_ts);
            let h_cand = (h_idx > 0)
                .then(|| &histograms[h_idx - 1])
                .filter(|p| p.ts > lo);
            match (f_cand, h_cand) {
                (Some(fp), Some(hp)) if fp.ts >= hp.ts => {
                    if !is_stale_nan(fp.val) {
                        *total_queryable += 1;
                        *samples_read += 1;
                        *max_win = (*max_win).max(1);
                        f_out.push((step as u32, fp.val));
                    }
                }
                (Some(_), Some(hp)) | (None, Some(hp)) => {
                    if !hp.hist.is_stale() {
                        *total_queryable += 1;
                        *samples_read += 1;
                        *max_win = (*max_win).max(hp.hist.sample_size());
                        let mut hist = hp.hist.clone();
                        if req.stats_hint_mode
                            && hp.reset_from_prior
                            && hist.counter_reset_hint == CounterResetHint::Unknown
                        {
                            hist.counter_reset_hint = CounterResetHint::CounterReset;
                        }
                        h_out.push((
                            step as u32,
                            HPoint {
                                ts,
                                hist,
                                st: 0,
                                reset_from_prior: false,
                            },
                        ));
                    }
                }
                (Some(fp), None) => {
                    if !is_stale_nan(fp.val) {
                        *total_queryable += 1;
                        *samples_read += 1;
                        *max_win = (*max_win).max(1);
                        f_out.push((step as u32, fp.val));
                    }
                }
                (None, None) => {}
            }
        }
        return Ok((f_out, h_out));
    }

    // Matrix function over mixed/histogram series: delegate each step window to `zm_promql::functions::eval_function`.
    let raw_vs = zm_promql::ast::VectorSelector {
        name: metric.get("__name__").to_owned(),
        matchers: Vec::new(),
        pos: req.arg_pos,
        offset_ms: req.offset_ms,
        offset_expr: None,
        has_offset: req.offset_ms != 0,
        timestamp_ms: req.pinned_ts,
        start_or_end: None,
        anchored: req.anchored,
        smoothed: req.smoothed,
    };
    let raw_ms = zm_promql::ast::Expr::MatrixSelector(zm_promql::ast::MatrixSelector {
        vector: raw_vs,
        range_ms: req.window_ms,
        range_expr: None,
        has_duration_expr: false,
    });
    let raw_args: Vec<zm_promql::ast::Expr> = match req.op {
        WindowOp::QuantileOverTime(q) => vec![
            zm_promql::ast::Expr::NumberLiteral(q, req.param_pos),
            raw_ms,
        ],
        WindowOp::PredictLinear(t) => vec![
            raw_ms,
            zm_promql::ast::Expr::NumberLiteral(t, req.param_pos),
        ],
        _ => vec![raw_ms],
    };

    for step in 0..grid.count {
        let ts = grid.ts(step);
        let eval_ts = req.pinned_ts.unwrap_or(ts).saturating_sub(req.offset_ms);
        let range_start = eval_ts.saturating_sub(req.window_ms);
        let slice_bounds = |len: usize, ts_at: &dyn Fn(usize) -> i64| -> (usize, usize) {
            let pp = |pred: &dyn Fn(i64) -> bool| -> usize {
                let (mut l, mut r) = (0, len);
                while l < r {
                    let m = l + (r - l) / 2;
                    if pred(ts_at(m)) {
                        l = m + 1;
                    } else {
                        r = m;
                    }
                }
                l
            };
            if req.anchored || req.smoothed {
                let anchor_min = range_start.saturating_sub(req.lookback_ms);
                let min_idx = pp(&|t| t <= anchor_min);
                let first = pp(&|t| t <= range_start).saturating_sub(1).max(min_idx);
                let last = if req.smoothed {
                    let smooth_max = eval_ts.saturating_add(req.lookback_ms);
                    let max_idx = pp(&|t| t <= smooth_max);
                    (pp(&|t| t < eval_ts) + 1).min(max_idx)
                } else {
                    pp(&|t| t <= eval_ts)
                };
                (first.min(last), last)
            } else {
                (pp(&|t| t <= range_start), pp(&|t| t <= eval_ts))
            }
        };
        let (flo, fhi) = slice_bounds(floats.len(), &|i| floats[i].ts);
        let win_f: Vec<FPoint> = floats[flo..fhi]
            .iter()
            .copied()
            .filter(|p| !is_stale_nan(p.val))
            .collect();
        let (hlo, hhi) = slice_bounds(histograms.len(), &|i| histograms[i].ts);
        let win_h: Vec<HPoint> = histograms[hlo..hhi]
            .iter()
            .filter(|p| !p.hist.is_stale())
            .map(|p| {
                let mut hp = p.clone();
                if req.stats_hint_mode
                    && hp.reset_from_prior
                    && hp.hist.counter_reset_hint == CounterResetHint::Unknown
                {
                    hp.hist.counter_reset_hint = CounterResetHint::CounterReset;
                }
                hp
            })
            .collect();
        let win_samples = win_f.len() + win_h.iter().map(|h| h.hist.sample_size()).sum::<usize>();
        if win_samples == 0 {
            continue;
        }
        *max_win = (*max_win).max(win_samples);
        *total_queryable += win_samples;
        if step == 0 || req.pinned_ts.is_none() {
            if step == 0 {
                *samples_read += win_samples;
            } else {
                let cutoff = eval_ts.saturating_sub(grid.step_ms);
                let fs = win_f.partition_point(|p| p.ts <= cutoff);
                let hs = win_h.partition_point(|p| p.ts <= cutoff);
                *samples_read += (win_f.len() - fs)
                    + win_h[hs..]
                        .iter()
                        .map(|h| h.hist.sample_size())
                        .sum::<usize>();
            }
        }
        let mat_arg = zm_promql::functions::FuncArg::Matrix(vec![zm_promql::Series {
            metric: metric.clone(),
            floats: win_f,
            histograms: win_h,
        }]);
        let args = match req.op {
            WindowOp::QuantileOverTime(q) => {
                vec![zm_promql::functions::FuncArg::Scalar(q), mat_arg]
            }
            WindowOp::PredictLinear(t) => vec![mat_arg, zm_promql::functions::FuncArg::Scalar(t)],
            _ => vec![mat_arg],
        };
        let mut fctx = zm_promql::functions::FuncContext {
            expr_text: "",
            ts,
            start_ms: grid.start_ms,
            end_ms: grid.end_ms,
            lookback_ms: req.lookback_ms,
            use_start_timestamps: req.use_start_timestamps,
            is_range: grid.is_range(),
            call_pos: req.arg_pos,
            raw_args: &raw_args,
            annos,
        };
        if let zm_promql::functions::FuncOut::Vector(mut vec) =
            zm_promql::functions::eval_function(req.op.as_func_name(), args, &mut fctx)?
            && let Some(sample) = vec.pop()
        {
            match sample.value {
                zm_promql::value::SampleValue::Float(v) => f_out.push((step as u32, v)),
                zm_promql::value::SampleValue::Histogram(h) => h_out.push((
                    step as u32,
                    HPoint {
                        ts,
                        hist: *h,
                        st: 0,
                        reset_from_prior: false,
                    },
                )),
            }
        }
    }
    Ok((f_out, h_out))
}
