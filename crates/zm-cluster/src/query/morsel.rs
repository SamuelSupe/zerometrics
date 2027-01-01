//! Storage-backed `MorselSource` and `CatalogView` over local `Snapshot` with atomic CAS memory cap (Fix B3).
use super::{
    Context, batch::Windows, decode_detailed_points, detailed_bytes, fpoint, to_catalog_matchers,
};
use crate::catalog::{Catalog, Matcher, NameId, ValueId};
use crate::storage::{Selected, SelectionLimit, Snapshot, floats::Unsupported};
use anyhow::{Result, ensure};
use hashbrown::{HashMap, HashSet};
use std::sync::atomic::Ordering::Relaxed;
use zm_promql::functions::{BorrowedRangeScratch, SeriesWindowOut, eval_series_window_slice};
use zm_promql::{
    BatchValues, CatalogView, CompiledSelector, ExtractedLabels, FPoint, HistOverlay, KeyArena,
    MorselEval, MorselSource, MorselStats, SelectedSeries, WindowMorselReq, WindowOp,
    canonical_has_metadata_labels, pack_step_rows_auto,
};

fn meta_ids(cat: &Catalog) -> Vec<NameId> {
    [cat.name_id("__type__"), cat.name_id("__unit__")]
        .into_iter()
        .flatten()
        .collect()
}
fn has_meta(cat: &Catalog, id: u32, meta: &[NameId]) -> bool {
    meta.iter()
        .any(|&n| cat.series_label_value_id(id, n).is_some())
}
fn mk_eval(
    active_ids: Vec<u32>,
    values: BatchValues,
    all_safe_finite: bool,
    (q, r, m, spans, fb): (usize, usize, usize, bool, bool),
) -> MorselEval {
    let stats = MorselStats {
        total_queryable: q,
        samples_read: r,
        max_win_samples: m,
        used_float_spans: spans,
        fell_back: fb,
    };
    MorselEval {
        active_ids,
        values,
        histograms: None,
        all_safe_finite,
        annotations: Default::default(),
        stats,
    }
}
#[derive(Clone)]
pub(super) struct LocalCatalogView(pub(super) Snapshot);
impl LocalCatalogView {
    #[cfg(test)]
    pub(super) fn new(snapshot: Snapshot) -> Self {
        Self(snapshot)
    }
}
impl CatalogView for LocalCatalogView {
    fn name_id(&self, name: &str) -> Option<u32> {
        self.0.with_catalog(|cat| cat.name_id(name))
    }
    fn project_batch(
        &self,
        ids: &[u32],
        grouping: &[String],
        _: bool,
        plain: bool,
        drop_name: bool,
        out: &mut KeyArena,
    ) -> Result<(usize, bool)> {
        let (mut total, mut had_meta, drop) = (0usize, false, !plain || drop_name);
        let (mut buf, mut pairs) = (Vec::with_capacity(128), Vec::with_capacity(16));
        self.0.with_catalog(|cat| {
            let meta = meta_ids(cat);
            let mut excl = if drop { meta.clone() } else { vec![] };
            if !plain {
                excl.extend(grouping.iter().filter_map(|g| cat.name_id(g)));
            }
            for &id in ids {
                if drop {
                    had_meta |= !meta.is_empty() && !had_meta && has_meta(cat, id, &meta);
                    cat.series_pairs_without(id, &excl, true, &mut pairs);
                    cat.encode_pairs_into(&pairs, &mut buf);
                } else {
                    cat.key_into(id, &mut buf);
                    let m = !meta.is_empty() && !had_meta;
                    had_meta |= m && canonical_has_metadata_labels(&buf);
                }
                total += buf.len();
                out.push(&buf);
            }
        });
        Ok((total, had_meta))
    }
    fn extract_labels_batch(&self, ids: &[u32], names: &[&str], out: &mut ExtractedLabels) {
        out.reset(names.len(), ids.len());
        if ids.is_empty() || names.is_empty() {
            return;
        }
        self.0.with_catalog(|cat| {
            let active: Vec<_> = names
                .iter()
                .enumerate()
                .filter_map(|(c, &n)| cat.name_id(n).map(|id| (c, id)))
                .collect();
            if active.is_empty() {
                return;
            }
            let nids: Vec<NameId> = active.iter().map(|&(_, n)| n).collect();
            let mut map = HashMap::<ValueId, u32>::with_capacity(64);
            let mut row_vids = vec![None; nids.len()];
            for (row, &id) in ids.iter().enumerate() {
                cat.series_label_value_ids(id, &nids, &mut row_vids);
                for (&(col, _), &v) in active.iter().zip(&row_vids) {
                    if let Some(v) = v {
                        let b = cat.value_str(v).as_bytes();
                        let lv = *map.entry(v).or_insert_with(|| out.push_value(b));
                        out.set(row, col, lv);
                    }
                }
            }
        });
    }
    fn collect_non_counter_names(&self, ids: &[u32]) -> Vec<String> {
        const SFX: [&str; 4] = ["_total", "_sum", "_count", "_bucket"];
        let (mut out, mut seen) = (Vec::new(), HashSet::<ValueId>::new());
        self.0.with_catalog(|cat| {
            let Some(mn) = cat.metric_name_id() else {
                return;
            };
            for &id in ids {
                if let Some(v) = cat.series_label_value_id(id, mn)
                    && seen.insert(v)
                {
                    let n = cat.value_str(v);
                    if !n.is_empty() && !SFX.iter().any(|s| n.ends_with(s)) {
                        out.push(n.to_owned());
                    }
                }
            }
        });
        out
    }
    fn canonical_key(&self, id: u32, drop_name: bool, out: &mut Vec<u8>) {
        self.0.with_catalog(|cat| {
            if drop_name {
                let mut pairs = Vec::with_capacity(16);
                cat.series_pairs_without(id, &meta_ids(cat), true, &mut pairs);
                cat.encode_pairs_into(&pairs, out);
            } else {
                cat.key_into(id, out);
            }
        });
    }
    fn label_of(&self, id: u32, name: &str) -> String {
        self.0.with_catalog(|cat| {
            let v = cat
                .name_id(name)
                .and_then(|n| cat.series_label_value_id(id, n));
            v.map_or_else(String::new, |v| cat.value_str(v).to_owned())
        })
    }
    fn catalog_has_metadata_labels(&self) -> bool {
        self.0.with_catalog(|c| {
            c.label_value_count("__type__") > 0 || c.label_value_count("__unit__") > 0
        })
    }
    fn has_any_metadata_labels(&self, ids: &[u32]) -> bool {
        !ids.is_empty()
            && self.0.with_catalog(|cat| {
                let meta = meta_ids(cat);
                !meta.is_empty() && ids.iter().any(|&id| has_meta(cat, id, &meta))
            })
    }
}
pub(super) struct LocalMorselSource<'a> {
    ctx: &'a Context,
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
        catalog: &'a LocalCatalogView,
        sel: &CompiledSelector,
        hi: i64,
    ) -> Result<Self> {
        ctx.check()?;
        ctx.wait_test_query_gate()?;
        ctx.read_through.fetch_max(hi, Relaxed);
        let (snap, matchers) = (&catalog.0, to_catalog_matchers(&sel.matchers));
        let cfg = snap.config();
        let lim = cfg.query_max_series;
        let ids = snap.try_matching(&matchers, lim, |i, v| sel.matches(i, v), || ctx.check())?;
        let mut names = sel.matchers.iter().filter(|m| m.name == crate::model::NAME);
        let exact_metric_name = match (names.next(), names.next()) {
            (Some(m), None) if m.op == 0 && !m.value.is_empty() => Some(m.value.clone()),
            _ => None,
        };
        let (selector, has_derived) = (sel.clone(), !cfg.tiers.is_empty());
        Ok(Self {
            ctx,
            catalog,
            selector,
            matchers,
            ids,
            exact_metric_name,
            has_derived,
        })
    }
    fn lim(&self) -> usize {
        self.catalog.0.config().query_memory_mib << 20
    }
    fn remaining_budget(&self) -> usize {
        self.lim().saturating_sub(self.ctx.bytes.load(Relaxed))
    }
    /// Fix B3: race-free atomic CAS reservation against `query_memory_mib` across parallel Rayon workers!
    fn charge_bytes(&self, used: usize) -> Result<()> {
        if used == 0 {
            return Ok(());
        }
        let lim = self.lim();
        let upd = |c: usize| c.checked_add(used).filter(|&n| n <= lim);
        let r = self.ctx.bytes.try_update(Relaxed, Relaxed, upd);
        r.map_err(|_| SelectionLimit::Memory)?;
        self.ctx.profile.selected_bytes.fetch_add(used, Relaxed);
        Ok(())
    }
    fn refund_bytes(&self, amt: usize) {
        if amt > 0 {
            self.ctx.bytes.fetch_sub(amt, Relaxed);
            self.ctx.profile.selected_bytes.fetch_sub(amt, Relaxed);
        }
    }
    fn spans_eligible(&self, r: &WindowMorselReq) -> bool {
        let cfg = self.catalog.0.config();
        let sm = !r.smoothed || matches!(r.op, WindowOp::Timestamp { .. });
        let ok = !r.use_start_timestamps && !r.anchored && sm && r.pinned_ts.is_none();
        let ok = ok && !r.collect_stats && r.step_params.is_none() && r.op.supports_span();
        cfg.batch_queries && cfg.quotas.query_max_samples.is_none() && ok && r.grid.count <= 11_001
    }
    fn try_eval_morsel_spans(
        &self,
        ids: &[u32],
        req: &WindowMorselReq,
    ) -> Result<Option<MorselEval>> {
        let Ok((mut win_eval, lo, adj_end)) = Windows::from_morsel_req(req) else {
            return Ok(None);
        };
        let rem_start = self.remaining_budget();
        ensure!(rem_start > 0, SelectionLimit::Memory);
        let (mut rem, snap) = (rem_start, &self.catalog.0);
        let spans = match snap.float_spans(ids, lo, adj_end, &mut rem, || self.ctx.check()) {
            Ok(s) => s,
            Err(e) if e.is::<Unsupported>() => return Ok(None),
            Err(e) => return Err(e),
        };
        let mut charged = 0usize;
        let mut charge = |u: usize| -> Result<()> {
            self.charge_bytes(u)?;
            charged = charged.saturating_add(u);
            Ok(())
        };
        charge(rem_start - rem)?;
        let steps = req.grid.count;
        let (mut active, mut all_dense) = (Vec::with_capacity(ids.len()), true);
        let (mut dense, mut sparse) = (Vec::new(), Vec::<Vec<(u32, f64)>>::new());
        let (mut safe, mut pts, mut max_win, mut pending) = (true, 0usize, 0usize, 0usize);
        for (i, (&id, span_opt)) in ids.iter().zip(&spans).enumerate() {
            if i % 32 == 0 {
                self.ctx.check()?;
            }
            let Some(span) = span_opt else { continue };
            max_win = max_win.max(span.len());
            let direct = win_eval.prepare_span(span) && all_dense;
            if direct && dense.is_empty() {
                dense.reserve(ids.len().saturating_mul(steps).min(512_000));
            }
            let (mut row, start_len) = (Vec::new(), dense.len());
            if !direct {
                row.reserve(steps.min(256));
            }
            let mut on_pt = |s, f: f64| {
                safe &= f.abs() < 1e290;
                if direct {
                    dense.push(f)
                } else {
                    row.push((s as u32, f))
                }
            };
            if let Err(e) = win_eval.eval_prepared_with(span, || self.ctx.check(), &mut on_pt) {
                self.refund_bytes(charged);
                if e.is::<Unsupported>() {
                    return Ok(None);
                }
                return Err(e);
            }
            let dl = dense.len() - start_len;
            let emitted = if direct { dl } else { row.len() };
            if emitted == 0 {
                continue;
            }
            if !direct && all_dense {
                all_dense = false;
                let to_row =
                    |r: &[f64]| r.iter().enumerate().map(|(s, &v)| (s as u32, v)).collect();
                sparse = dense.chunks_exact(steps).map(to_row).collect();
                dense = Vec::new();
            }
            if !all_dense {
                sparse.push(row);
            }
            active.push(id);
            pts += emitted;
            let add = emitted * if all_dense { 8 } else { 12 } + if all_dense { 4 } else { 24 };
            pending = pending.saturating_add(add);
            if pending >= 32_768 {
                charge(std::mem::take(&mut pending))?;
            }
        }
        charge(pending)?;
        let values = if active.is_empty() {
            BatchValues::empty_dense(steps)
        } else if all_dense {
            let present = vec![];
            BatchValues::Dense {
                vals: dense,
                present,
                steps,
            }
        } else {
            pack_step_rows_auto(steps, &sparse).0
        };
        let st = (pts, pts, max_win, true, false);
        Ok(Some(mk_eval(active, values, safe, st)))
    }
    fn eval_morsel_detailed(
        &self,
        ids: &[u32],
        req: &WindowMorselReq,
        fell_back: bool,
    ) -> Result<MorselEval> {
        let (steps, (lo, hi), budget) =
            (req.grid.count, req.time_bounds(), self.remaining_budget());
        ensure!(budget > 0, SelectionLimit::Memory);
        let (rows, pv) = self.ctx.load_rows(&self.catalog.0, ids, (lo, hi, budget))?;
        let mut prev = pv.into_iter();
        let mut active = Vec::with_capacity(ids.len());
        let mut out_rows = Vec::with_capacity(ids.len());
        let (mut out_hists, mut out, mut pending) =
            (HistOverlay::new(), SeriesWindowOut::default(), 0usize);
        let (mut fpts, mut sc) = (Vec::<FPoint>::new(), BorrowedRangeScratch::default());
        for (i, (&id, row)) in ids.iter().zip(rows).enumerate() {
            if i % 32 == 0 {
                self.ctx.check()?;
            }
            let prior = row.histogram().then(|| prev.next().flatten()).flatten();
            let hists = match row {
                Selected::Plain(pairs) if !pairs.is_empty() => {
                    pending = pending.saturating_add(24 + pairs.len() * 16);
                    fpts.clear();
                    fpts.extend(pairs.into_iter().map(|[t, b]| fpoint(t as i64, b, 0)));
                    vec![]
                }
                Selected::Detailed(pts) if !pts.is_empty() => {
                    pending = pending.saturating_add(24 + detailed_bytes(&pts));
                    let (f, h) = decode_detailed_points(&pts, prior.as_ref())?;
                    fpts = f;
                    h
                }
                _ => continue,
            };
            out.f_out.reserve(steps.min(256));
            let mut name = || match &self.exact_metric_name {
                Some(n) => n.clone(),
                None => self.catalog.label_of(id, crate::model::NAME),
            };
            let mut chk = || self.ctx.check();
            eval_series_window_slice(&fpts, &hists, req, &mut name, &mut sc, &mut out, &mut chk)?;
            if !out.f_out.is_empty() || !out.h_out.is_empty() {
                let fo = std::mem::take(&mut out.f_out);
                let ho = std::mem::take(&mut out.h_out);
                pending = pending.saturating_add(24 + fo.len() * 12);
                for (_, p) in &ho {
                    pending = pending.saturating_add(p.hist.sample_size().saturating_mul(16));
                }
                if !ho.is_empty() {
                    out_hists.push((active.len(), ho));
                }
                active.push(id);
                out_rows.push(fo);
            }
            if pending >= 32_768 {
                self.charge_bytes(std::mem::take(&mut pending))?;
            }
        }
        self.charge_bytes(pending)?;
        let (values, safe) = pack_step_rows_auto(steps, &out_rows);
        let (q, r, m) = (out.total_queryable, out.samples_read, out.max_win);
        let mut ev = mk_eval(active, values, safe, (q, r, m, false, fell_back));
        (ev.histograms, ev.annotations) = ((!out_hists.is_empty()).then_some(out_hists), out.annos);
        Ok(ev)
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
    fn catalog(&self) -> &dyn CatalogView {
        self.catalog
    }
    fn eval_window_morsel(
        &self,
        range: std::ops::Range<usize>,
        req: &WindowMorselReq,
    ) -> Result<MorselEval> {
        self.ctx.check()?;
        let ids = &self.ids[range];
        if ids.is_empty() {
            let v = BatchValues::empty_dense(req.grid.count);
            return Ok(mk_eval(vec![], v, true, (0, 0, 0, false, false)));
        }
        let tried = self.spans_eligible(req);
        if tried && let Some(ev) = self.try_eval_morsel_spans(ids, req)? {
            return Ok(ev);
        }
        self.eval_morsel_detailed(ids, req, tried)
    }
    fn derived_series(&self, lo: i64, hi: i64) -> Result<Vec<SelectedSeries>> {
        if !self.has_derived {
            return Ok(vec![]);
        }
        let (rem, c, ms) = (
            self.remaining_budget(),
            &self.catalog.0,
            (&self.matchers[..], &self.selector),
        );
        let (out, charged) = self.ctx.load_derived(c, ms, (lo, hi, rem))?;
        self.charge_bytes(charged)?;
        Ok(out)
    }
}
