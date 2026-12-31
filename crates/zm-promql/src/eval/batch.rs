//! Uniform SoA `SeriesBatch` intermediate representation with late label materialization.
//! Every physical operator in the unified engine consumes and produces `SeriesBatch`,
//! avoiding eager `Labels(Vec<(String, String)>)` and 24-byte `FPoint` allocations.
use super::EvalError;
use crate::{
    format::compare_canonical_keys,
    options::SAMPLE_LIMIT,
    value::{
        BatchValues, CatalogView, EvalValue, FPoint, HPoint, HistOverlay, KeyArena, Labels, Sample,
        SampleValue, Series, SeriesKey, StepGrid, canonical_drop_name, canonical_from_labels,
    },
};
use hashbrown::{HashMap, HashTable};
use std::hash::BuildHasher;

/// Compact SoA batch of evaluated series over a shared `StepGrid` (instant: `count == 1`, range: `count >= 1`).
#[derive(Clone, Debug)]
pub struct SeriesBatch {
    pub grid: StepGrid,
    pub keys: Vec<SeriesKey>,
    pub arena: KeyArena,
    pub values: BatchValues,
    pub histograms: Option<HistOverlay>,
    /// True when all series keys in `self.keys` are already known to be unique (enables O(1) skip of duplicate checks).
    pub keys_guaranteed_unique: bool,
    /// True when all float values in `values` are finite and `|v| < 1e290`.
    pub all_safe_finite: bool,
}

/// Result of evaluating a PromQL expression over a `StepGrid` in the unified physical engine.
#[derive(Clone, Debug)]
pub enum EvalBatchOut {
    /// Vector/Matrix result represented as a compact SoA `SeriesBatch`.
    Batch(SeriesBatch),
    /// Constant scalar identical at every step (e.g., `42`, `pi()`, `1 + 2`).
    ConstScalar(f64),
    /// Time-varying scalar evaluated at each step of `StepGrid` (e.g., `time()`, `scalar(vec)`).
    StepScalar(Vec<f64>),
}

impl SeriesBatch {
    pub fn empty(grid: StepGrid) -> Self {
        Self {
            grid,
            keys: Vec::new(),
            arena: KeyArena::default(),
            values: BatchValues::empty_dense(grid.count),
            histograms: None,
            keys_guaranteed_unique: true,
            all_safe_finite: true,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    #[inline]
    pub fn is_pure_float(&self) -> bool {
        self.histograms.as_ref().is_none_or(Vec::is_empty)
    }

    pub fn sample_count(&self) -> usize {
        let floats = self.values.total_points();
        let hists: usize = self
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .flat_map(|(_, pts)| pts.iter())
                    .map(|(_, hp)| hp.hist.sample_size())
                    .sum()
            })
            .unwrap_or(0);
        floats.saturating_add(hists)
    }

    /// Resolve a single series's canonical key bytes into `scratch` (or borrow directly from `arena`).
    #[inline]
    pub fn key_bytes<'a>(
        &'a self,
        si: usize,
        catalog: Option<&dyn CatalogView>,
        scratch: &'a mut Vec<u8>,
    ) -> &'a [u8] {
        match self.keys[si] {
            SeriesKey::Derived(idx) => self.arena.get(idx),
            SeriesKey::Storage { id, drop_name } => {
                scratch.clear();
                if let Some(cat) = catalog {
                    cat.canonical_key(id, drop_name, scratch);
                }
                scratch.as_slice()
            }
        }
    }

    /// Drop `__name__`, `__type__`, `__unit__` across all series in this batch (lazily for `Storage` keys!).
    pub fn drop_names_in_place(&mut self, _catalog: Option<&dyn CatalogView>) {
        let mut had_derived = false;
        let mut had_storage_drop_flip = false;
        for k in &mut self.keys {
            match k {
                SeriesKey::Storage { drop_name, .. } => {
                    if !*drop_name {
                        *drop_name = true;
                        had_storage_drop_flip = true;
                    }
                }
                SeriesKey::Derived(_) => had_derived = true,
            }
        }
        if had_derived {
            let mut new_arena = KeyArena::with_capacity(self.arena.len(), self.arena.byte_len());
            let mut tmp = Vec::with_capacity(128);
            for k in &mut self.keys {
                if let SeriesKey::Derived(idx) = k {
                    tmp.clear();
                    canonical_drop_name(self.arena.get(*idx), &mut tmp);
                    *idx = new_arena.push(&tmp);
                }
            }
            self.arena = new_arena;
            self.keys_guaranteed_unique = false;
        }
        if had_storage_drop_flip {
            // Dropping `__name__` can collapse distinct metric names or metadata-labeled series
            // onto the same labelset, so `merge_same_key` must verify uniqueness / merge disjoint steps.
            self.keys_guaranteed_unique = false;
        }
    }

    /// Build a `KeyArena` containing the resolved canonical key for every series `0..self.len()`.
    /// Batch-acquires the catalog lock at most ONCE for all `Storage` keys.
    pub fn resolve_all_canonical_keys(
        &self,
        catalog: Option<&dyn CatalogView>,
    ) -> (KeyArena, Vec<u32>) {
        let n = self.keys.len();
        let mut out_arena = KeyArena::with_capacity(n, n.saturating_mul(64));
        let mut map_idx = vec![0u32; n];

        // Collect Storage keys by drop_name flag so we lock the catalog at most twice.
        let mut keep_pos = Vec::new();
        let mut keep_ids = Vec::new();
        let mut drop_pos = Vec::new();
        let mut drop_ids = Vec::new();
        for (si, &k) in self.keys.iter().enumerate() {
            match k {
                SeriesKey::Derived(idx) => {
                    map_idx[si] = out_arena.push(self.arena.get(idx));
                }
                SeriesKey::Storage {
                    id,
                    drop_name: false,
                } => {
                    keep_pos.push(si);
                    keep_ids.push(id);
                }
                SeriesKey::Storage {
                    id,
                    drop_name: true,
                } => {
                    drop_pos.push(si);
                    drop_ids.push(id);
                }
            }
        }
        if let Some(cat) = catalog {
            if !keep_ids.is_empty() {
                let base = out_arena.len() as u32;
                cat.materialize_keys(&keep_ids, false, &mut out_arena);
                for (i, si) in keep_pos.into_iter().enumerate() {
                    map_idx[si] = base + i as u32;
                }
            }
            if !drop_ids.is_empty() {
                let base = out_arena.len() as u32;
                cat.materialize_keys(&drop_ids, true, &mut out_arena);
                for (i, si) in drop_pos.into_iter().enumerate() {
                    map_idx[si] = base + i as u32;
                }
            }
        }
        (out_arena, map_idx)
    }

    /// Exact port of Prometheus `mergeSeriesWithSameLabelset` / `ensure_unique_labels` on `SeriesBatch`:
    /// - O(1) skip when `self.keys_guaranteed_unique` is true!
    /// - For range queries: merges disjoint-timestamp series with the same canonical key,
    ///   and returns 422 `"vector cannot contain metrics with the same labelset"` if any step overlaps.
    /// - For instant queries (`grid.count == 1`): any duplicate key among active series is a 422 error.
    pub fn merge_same_key(&mut self, catalog: Option<&dyn CatalogView>) -> Result<(), EvalError> {
        if self.keys_guaranteed_unique || self.keys.len() <= 1 {
            self.keys_guaranteed_unique = true;
            return Ok(());
        }
        let n = self.keys.len();
        let (resolved_arena, key_map) = self.resolve_all_canonical_keys(catalog);
        let hasher = foldhash::fast::RandomState::default();
        let mut table: HashTable<usize> = HashTable::with_capacity(n);
        let mut has_dup = false;
        for si in 0..n {
            let kb = resolved_arena.get(key_map[si]);
            let h = hasher.hash_one(kb);
            if table
                .find(h, |&prev| resolved_arena.get(key_map[prev]) == kb)
                .is_some()
            {
                has_dup = true;
                break;
            }
            table.insert_unique(h, si, |&idx| {
                hasher.hash_one(resolved_arena.get(key_map[idx]))
            });
        }
        if !has_dup {
            self.keys_guaranteed_unique = true;
            return Ok(());
        }

        // Group series indices by canonical key.
        let mut group_table: HashTable<usize> = HashTable::with_capacity(n);
        let mut groups: Vec<(u32, Vec<usize>)> = Vec::with_capacity(n);
        for (si, &kidx) in key_map.iter().enumerate().take(n) {
            let kb = resolved_arena.get(kidx);
            let h = hasher.hash_one(kb);
            if let Some(&gi) = group_table.find(h, |&gi| resolved_arena.get(groups[gi].0) == kb) {
                groups[gi].1.push(si);
            } else {
                let gi = groups.len();
                groups.push((kidx, vec![si]));
                group_table.insert_unique(h, gi, |&idx| {
                    hasher.hash_one(resolved_arena.get(groups[idx].0))
                });
            }
        }

        // Build histogram lookup by original series_idx if needed.
        let hist_map: HashMap<usize, usize> = self
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();

        let mut new_arena = KeyArena::with_capacity(groups.len(), resolved_arena.byte_len());
        let mut new_keys = Vec::with_capacity(groups.len());
        let mut offsets = Vec::with_capacity(groups.len() + 1);
        offsets.push(0u32);
        let mut step_idx = Vec::with_capacity(self.values.total_points());
        let mut vals = Vec::with_capacity(self.values.total_points());
        let mut new_hists: HistOverlay = Vec::new();

        let mut merged_floats: Vec<(u32, f64)> = Vec::new();
        let mut merged_hists: Vec<(u32, HPoint)> = Vec::new();

        for (kidx, members) in groups {
            let out_si = new_keys.len();
            let new_kidx = new_arena.push(resolved_arena.get(kidx));
            new_keys.push(SeriesKey::Derived(new_kidx));
            if members.len() == 1 {
                let si = members[0];
                self.values.for_each_present(si, |s, v| {
                    step_idx.push(s);
                    vals.push(v);
                });
                offsets.push(step_idx.len() as u32);
                if let Some(&hi) = hist_map.get(&si)
                    && let Some(ov) = &self.histograms
                {
                    new_hists.push((out_si, ov[hi].1.clone()));
                }
                continue;
            }

            merged_floats.clear();
            merged_hists.clear();
            for &si in &members {
                self.values.for_each_present(si, |s, v| {
                    merged_floats.push((s, v));
                });
                if let Some(&hi) = hist_map.get(&si)
                    && let Some(ov) = &self.histograms
                {
                    merged_hists.extend(ov[hi].1.iter().cloned());
                }
            }
            merged_floats.sort_unstable_by_key(|&(s, _)| s);
            for w in merged_floats.windows(2) {
                if w[0].0 == w[1].0 {
                    return Err(EvalError::Execution(
                        "vector cannot contain metrics with the same labelset".into(),
                    ));
                }
            }
            merged_hists.sort_unstable_by_key(|(s, _)| *s);
            for w in merged_hists.windows(2) {
                if w[0].0 == w[1].0 {
                    return Err(EvalError::Execution(
                        "vector cannot contain metrics with the same labelset".into(),
                    ));
                }
            }
            // Check float/histogram overlap on same step.
            let (mut fi, mut hi) = (0usize, 0usize);
            while fi < merged_floats.len() && hi < merged_hists.len() {
                match merged_floats[fi].0.cmp(&merged_hists[hi].0) {
                    std::cmp::Ordering::Equal => {
                        return Err(EvalError::Execution(
                            "vector cannot contain metrics with the same labelset".into(),
                        ));
                    }
                    std::cmp::Ordering::Less => fi += 1,
                    std::cmp::Ordering::Greater => hi += 1,
                }
            }
            for &(s, v) in &merged_floats {
                step_idx.push(s);
                vals.push(v);
            }
            offsets.push(step_idx.len() as u32);
            if !merged_hists.is_empty() {
                new_hists.push((out_si, std::mem::take(&mut merged_hists)));
            }
        }

        self.keys = new_keys;
        self.arena = new_arena;
        self.values = BatchValues::Sparse {
            offsets,
            step_idx,
            vals,
        };
        self.histograms = (!new_hists.is_empty()).then_some(new_hists);
        self.keys_guaranteed_unique = true;
        Ok(())
    }

    /// Convert a `Vec<Series>` (e.g. from cluster window pushdown or fallback) into a `SeriesBatch`.
    pub fn from_series_vec(grid: StepGrid, series: Vec<Series>) -> Self {
        if series.is_empty() {
            return Self::empty(grid);
        }
        let n = series.len();
        let mut arena = KeyArena::with_capacity(n, n.saturating_mul(64));
        let mut keys = Vec::with_capacity(n);
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let total_floats: usize = series.iter().map(|s| s.floats.len()).sum();
        let mut step_idx = Vec::with_capacity(total_floats);
        let mut vals = Vec::with_capacity(total_floats);
        let mut hists: HistOverlay = Vec::new();
        let mut all_safe = true;
        let mut key_buf = Vec::with_capacity(128);

        for (si, s) in series.into_iter().enumerate() {
            key_buf.clear();
            canonical_from_labels(&s.metric, &mut key_buf);
            let kidx = arena.push(&key_buf);
            keys.push(SeriesKey::Derived(kidx));
            for fp in s.floats {
                let sidx = if grid.step_ms > 0 {
                    ((fp.ts - grid.start_ms) / grid.step_ms) as u32
                } else {
                    0
                };
                if !fp.val.is_finite() || fp.val.abs() >= 1e290 {
                    all_safe = false;
                }
                step_idx.push(sidx);
                vals.push(fp.val);
            }
            offsets.push(step_idx.len() as u32);
            if !s.histograms.is_empty() {
                let mut hpts = Vec::with_capacity(s.histograms.len());
                for hp in s.histograms {
                    let sidx = if grid.step_ms > 0 {
                        ((hp.ts - grid.start_ms) / grid.step_ms) as u32
                    } else {
                        0
                    };
                    hpts.push((sidx, hp));
                }
                hists.push((si, hpts));
            }
        }
        Self {
            grid,
            keys,
            arena,
            values: BatchValues::Sparse {
                offsets,
                step_idx,
                vals,
            },
            histograms: (!hists.is_empty()).then_some(hists),
            keys_guaranteed_unique: false,
            all_safe_finite: all_safe,
        }
    }

    /// Zero-`Labels` conversion to canonical-key float rows for direct JSON encoding (`encode_batch_floats_json`).
    /// Returns `None` if this batch contains native histograms.
    #[allow(clippy::type_complexity)]
    pub fn to_batch_rows(
        &self,
        catalog: Option<&dyn CatalogView>,
        limit: usize,
        is_range: bool,
    ) -> Option<(Vec<(Vec<u8>, Vec<[u64; 2]>)>, bool)> {
        if !self.is_pure_float() {
            return None;
        }
        let n = self.keys.len();
        if n == 0 {
            return Some((Vec::new(), false));
        }
        let (resolved_arena, key_map) = self.resolve_all_canonical_keys(catalog);
        let mut rows: Vec<(Vec<u8>, Vec<[u64; 2]>)> = Vec::with_capacity(n);
        for (si, &kidx) in key_map.iter().enumerate().take(n) {
            let mut pts = Vec::new();
            self.values.for_each_present(si, |sidx, v| {
                pts.push([self.grid.ts(sidx as usize) as u64, v.to_bits()]);
            });
            if !pts.is_empty() {
                rows.push((resolved_arena.get(kidx).to_vec(), pts));
            }
        }
        if is_range {
            rows.sort_by(|a, b| compare_canonical_keys(&a.0, &b.0));
        }
        let mut truncated = false;
        if limit > 0 && rows.len() > limit {
            rows.truncate(limit);
            truncated = true;
        }
        Some((rows, truncated))
    }

    /// Late label materialization: converts ONLY the final output series to `EvalValue::Vector` or `EvalValue::Matrix`.
    pub fn to_eval_value(
        &self,
        catalog: Option<&dyn CatalogView>,
        is_range: bool,
    ) -> Result<EvalValue, EvalError> {
        let n = self.keys.len();
        let (resolved_arena, key_map) = self.resolve_all_canonical_keys(catalog);
        let hist_map: HashMap<usize, usize> = self
            .histograms
            .as_ref()
            .map(|ov| {
                ov.iter()
                    .enumerate()
                    .map(|(hi, (si, _))| (*si, hi))
                    .collect()
            })
            .unwrap_or_default();

        if !is_range {
            let ts = self.grid.start_ms;
            let mut samples = Vec::with_capacity(n);
            for (si, &kidx) in key_map.iter().enumerate().take(n) {
                if let Some(v) = self.values.value_at(si, 0) {
                    let metric = Labels::from_canonical_key(resolved_arena.get(kidx))
                        .map_err(|e| EvalError::Execution(e.to_string()))?;
                    samples.push(Sample {
                        metric,
                        ts,
                        sample_ts: ts,
                        value: SampleValue::Float(v),
                    });
                } else if let Some(&hi) = hist_map.get(&si)
                    && let Some(ov) = &self.histograms
                    && let Some((_, hp)) = ov[hi].1.first()
                {
                    let metric = Labels::from_canonical_key(resolved_arena.get(kidx))
                        .map_err(|e| EvalError::Execution(e.to_string()))?;
                    samples.push(Sample {
                        metric,
                        ts,
                        sample_ts: hp.ts,
                        value: SampleValue::Histogram(Box::new(hp.hist.clone())),
                    });
                }
            }
            return Ok(EvalValue::Vector(samples));
        }

        let mut matrix = Vec::with_capacity(n);
        for (si, &kidx) in key_map.iter().enumerate().take(n) {
            let mut floats = Vec::new();
            self.values.for_each_present(si, |sidx, v| {
                floats.push(FPoint {
                    ts: self.grid.ts(sidx as usize),
                    val: v,
                    st: 0,
                });
            });
            let histograms: Vec<HPoint> = if let Some(&hi) = hist_map.get(&si)
                && let Some(ov) = &self.histograms
            {
                ov[hi]
                    .1
                    .iter()
                    .map(|&(sidx, ref hp)| {
                        let mut p = hp.clone();
                        p.ts = self.grid.ts(sidx as usize);
                        p
                    })
                    .collect()
            } else {
                Vec::new()
            };
            if !floats.is_empty() || !histograms.is_empty() {
                let metric = Labels::from_canonical_key(resolved_arena.get(kidx))
                    .map_err(|e| EvalError::Execution(e.to_string()))?;
                matrix.push(Series {
                    metric,
                    floats,
                    histograms,
                });
            }
        }
        matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
        Ok(EvalValue::Matrix(matrix))
    }
}

/// Charge output samples against `SAMPLE_LIMIT` cleanly.
#[inline]
pub(super) fn check_sample_limit(peak: usize) -> Result<(), EvalError> {
    if peak > SAMPLE_LIMIT {
        return Err(EvalError::Execution(format!(
            "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
        )));
    }
    Ok(())
}

/// Helper to pack a list of `(series_points)` into either `Dense` or CSR `Sparse` automatically
/// based on density (`< 66%` or `series * steps > 1_000_000` -> CSR `Sparse`, slashing ephemeral RAM 90%+!).
pub(super) fn pack_step_rows_auto(steps: usize, rows: &[Vec<(u32, f64)>]) -> (BatchValues, bool) {
    let n = rows.len();
    let total_pts: usize = rows.iter().map(Vec::len).sum();
    let dense_slots = n.saturating_mul(steps);
    let mut all_safe = true;
    if n == 0 {
        return (BatchValues::empty_dense(steps), true);
    }
    if steps == 1 && total_pts == n {
        let mut vals = Vec::with_capacity(n);
        for r in rows {
            let v = r[0].1;
            if !v.is_finite() || v.abs() >= 1e290 {
                all_safe = false;
            }
            vals.push(v);
        }
        return (
            BatchValues::Dense {
                vals,
                present: Vec::new(),
                steps: 1,
            },
            all_safe,
        );
    }
    let use_dense =
        dense_slots <= 1_000_000 && total_pts.saturating_mul(3) >= dense_slots.saturating_mul(2);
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
                if !v.is_finite() || v.abs() >= 1e290 {
                    all_safe = false;
                }
            }
        }
        (
            BatchValues::Dense {
                vals,
                present,
                steps,
            },
            all_safe,
        )
    } else {
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let mut step_idx = Vec::with_capacity(total_pts);
        let mut vals = Vec::with_capacity(total_pts);
        for r in rows {
            for &(sidx, v) in r {
                step_idx.push(sidx);
                vals.push(v);
                if !v.is_finite() || v.abs() >= 1e290 {
                    all_safe = false;
                }
            }
            offsets.push(step_idx.len() as u32);
        }
        (
            BatchValues::Sparse {
                offsets,
                step_idx,
                vals,
            },
            all_safe,
        )
    }
}
