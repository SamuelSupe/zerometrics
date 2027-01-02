mod labels;

use super::{
    Core,
    head::Head,
    segment::{Buffers, PageRef, Segment, decode_raw_page_points},
};
use crate::{
    catalog::{Catalog, Filter, Matcher},
    model::{Point, SeriesId},
    tenant::Ha,
};
use anyhow::{Result, ensure};
use parking_lot::RwLock;
use std::sync::Arc;

#[derive(Default, Clone)]
pub(super) struct PrefixVersions {
    entries: [(i64, u64); 16],
    len: usize,
}
impl PrefixVersions {
    pub(super) fn change(&mut self, first: i64, version: u64) {
        let start = first.saturating_sub(first.rem_euclid(5_000));
        self.len = self.entries[..self.len].partition_point(|&(t, _)| t < start);
        if self.len == self.entries.len() {
            let earliest = self.entries[0].0;
            self.entries.copy_within(1.., 0);
            self.entries[0].0 = earliest;
            self.len -= 1;
        }
        self.entries[self.len] = (start, version);
        self.len += 1;
    }
    fn through(&self, end: i64) -> u64 {
        let n = self.entries[..self.len].partition_point(|&(t, _)| t <= end);
        if n == 0 { 0 } else { self.entries[n - 1].1 }
    }
}

pub(super) fn match_ha_replica(
    cat: &Catalog,
    ha: &Ha,
    filters: &[Matcher],
    visible: usize,
    limit: Option<usize>,
    matches: &mut impl FnMut(usize, &str) -> bool,
    check: &mut impl FnMut() -> Result<()>,
) -> Result<Vec<SeriesId>> {
    let kept: Vec<_> = filters
        .iter()
        .enumerate()
        .filter(|(_, m)| m.name != ha.replica_label)
        .collect();
    let src: Vec<_> = kept.iter().map(|(_, m)| (*m).clone()).collect();
    let ids = cat.try_matching(
        &src,
        visible,
        visible,
        |i, v| matches(kept[i].0, v),
        &mut *check,
    )?;
    let mut out = Vec::new();
    for (n, id) in ids.into_iter().enumerate() {
        if n.is_multiple_of(512) {
            check()?;
        }
        let key = cat.key(id);
        let val = if ha.source(&key).is_some() {
            ""
        } else {
            crate::model::label(&key, &ha.replica_label)
        };
        let ok = filters
            .iter()
            .enumerate()
            .filter(|(_, m)| m.name == ha.replica_label)
            .all(|(i, m)| match m.op {
                0 => m.value == val,
                1 => m.value != val,
                _ => matches(i, val),
            });
        if ok {
            if let Some(lim) = limit {
                ensure!(out.len() < lim, crate::storage::SelectionLimit::Series(lim));
            }
            out.push(id);
        }
    }
    Ok(out)
}

#[derive(Clone)]
pub(super) struct Published {
    pub version: u64,
    pub range_epoch: u64,
    pub unchanged_before: i64,
    pub prefixes: Arc<PrefixVersions>,
    pub series: usize,
    pub limit: usize,
    pub head: Arc<RwLock<Head>>,
    pub frozen: Vec<(u64, Arc<RwLock<Head>>)>,
    pub segments: Vec<Arc<Segment>>,
    pub metadata: Arc<std::collections::BTreeMap<String, crate::model::Metadata>>,
    pub rollups: Arc<super::rollup::Directory>,
    pub head_min: i64,
    pub retained_from: i64,
    pub boundary: Option<Arc<Segment>>,
}

#[derive(Clone)]
pub struct Snapshot {
    pub(super) core: Arc<Core>,
    pub(super) state: Published,
    pub now: i64,
    pub cold: Arc<super::object::Budget>,
}

impl Snapshot {
    pub(super) fn pending_min(&self) -> i64 {
        self.state
            .frozen
            .iter()
            .map(|(_, h)| h.read().min)
            .fold(self.state.head_min, i64::min)
    }
    pub fn version(&self) -> u64 {
        self.state.version
    }
    pub fn metadata(&self) -> Arc<std::collections::BTreeMap<String, crate::model::Metadata>> {
        self.state.metadata.clone()
    }
    pub fn series_count(&self) -> usize {
        self.state.series
    }
    pub fn config(&self) -> &crate::config::Config {
        &self.core.config
    }
    pub fn runtime_controls(&self) -> crate::config::RuntimeControls {
        self.core.controls.read().clone()
    }
    pub fn query_exemplars<F>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo_ms: i64,
        hi_ms: i64,
        limit: usize,
    ) -> Result<Vec<super::exemplars::ExemplarSeries>>
    where
        F: Fn(usize, &str) -> bool,
    {
        self.core
            .exemplars
            .query(selectors, lo_ms, hi_ms, limit, self.now)
    }
    pub fn cardinality_status(&self) -> super::CardinalityStatus {
        let limits = self.core.controls.read().cardinality.clone();
        self.core
            .cardinality_tracker
            .lock()
            .snapshot(limits, &self.core.stats, 20)
    }
    pub fn tsdb_status(&self, top_n: usize) -> crate::catalog::TsdbStatus {
        let mut status = self.core.catalog.read().tsdb_status(top_n);
        status.head_stats.num_series = self.state.series;
        let mut min_t = i64::MAX;
        let mut max_t = i64::MIN;
        let mut chunks = self.state.segments.len();
        for seg in &self.state.segments {
            if seg.part.count > 0 {
                min_t = min_t.min(seg.part.min);
                max_t = max_t.max(seg.part.max);
            }
        }
        for (_, h) in &self.state.frozen {
            let g = h.read();
            if !g.is_empty() {
                chunks += 1;
                min_t = min_t.min(g.min);
                max_t = max_t.max(g.max);
            }
        }
        if self.state.limit > 0 {
            let g = self.state.head.read();
            if !g.is_empty() {
                chunks += 1;
                min_t = min_t.min(g.min);
                max_t = max_t.max(g.max);
            }
        }
        status.head_stats.chunk_count = chunks;
        if min_t <= max_t {
            status.head_stats.min_time = min_t;
            status.head_stats.max_time = max_t;
        } else {
            status.head_stats.min_time = 0;
            status.head_stats.max_time = 0;
        }
        status
    }
    #[doc(hidden)]
    pub fn rollup_window_count(&self, tier: &str) -> usize {
        self.state.rollups.get(tier).map_or(0, |m| m.len())
    }
    pub fn overlaps_archive(&self, lo: i64, hi: i64) -> bool {
        self.state
            .segments
            .iter()
            .any(|s| s.part.max >= lo && s.part.min <= hi && !s.local())
    }
    pub fn window_stamp(&self, lo: i64, hi: i64) -> Option<(u64, u64)> {
        (self.core.replicated
            && hi < self.state.unchanged_before
            && self.retained(lo) == lo
            && !self.overlaps_archive(lo, hi))
        .then(|| (self.core.window_id, self.state.prefixes.through(hi)))
    }
    pub fn range_boundary(&self) -> Option<(u64, i64)> {
        let c = self.config();
        (c.raw_retention.is_zero() && c.tiers.is_empty())
            .then_some((self.state.range_epoch, self.state.unchanged_before))
    }
    pub fn matching_with(
        &self,
        filters: &[Matcher],
        matches: impl FnMut(usize, &str) -> bool,
    ) -> Vec<SeriesId> {
        self.core
            .catalog
            .read()
            .matching_with(filters, self.state.series, matches)
    }
    pub fn try_matching(
        &self,
        filters: &[Matcher],
        limit: usize,
        mut matches: impl FnMut(usize, &str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<SeriesId>> {
        let cat = self.core.catalog.read();
        if let Some(ha) = &self.config().cluster_ha
            && filters.iter().any(|f| f.name == ha.replica_label)
        {
            return match_ha_replica(
                &cat,
                ha,
                filters,
                self.state.series,
                Some(limit),
                &mut matches,
                &mut check,
            );
        }
        cat.try_matching(filters, self.state.series, limit, matches, check)
    }
    pub fn matching(&self, filters: &[Filter]) -> Vec<SeriesId> {
        self.core
            .catalog
            .read()
            .matching(filters, self.state.series)
    }
    pub fn keys(&self, ids: &[u32]) -> Vec<Vec<u8>> {
        let cat = self.core.catalog.read();
        ids.iter().map(|&id| cat.key(id).to_vec()).collect()
    }
    pub fn raw(&self, ids: &[SeriesId], lo: i64, hi: i64) -> Result<Vec<Vec<Point>>> {
        self.raw_with(ids, lo, hi, &mut Buffers::for_snapshot(self))
    }
    pub(super) fn previous(&self, ids: &[SeriesId], before: i64) -> Result<Vec<Option<Point>>> {
        match before.checked_sub(1) {
            Some(hi) => self.latest_in_range(ids, hi, None, &mut Buffers::for_snapshot(self), true),
            None => Ok(vec![None; ids.len()]),
        }
    }
    pub(super) fn latest_for_write(
        &self,
        head: &Head,
        id: SeriesId,
        buf: &mut Buffers,
        _scratch: &mut Vec<Point>,
    ) -> Result<Option<Point>> {
        Ok(self
            .latest_in_range(&[id], i64::MAX, Some(head), buf, false)?
            .pop()
            .flatten())
    }

    fn latest_in_range(
        &self,
        ids: &[SeriesId],
        hi: i64,
        locked_head: Option<&Head>,
        buf: &mut Buffers,
        parallel: bool,
    ) -> Result<Vec<Option<Point>>> {
        ensure!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "storage requires sorted, unique series"
        );
        let mut best: Vec<Option<Point>> = vec![None; ids.len()];
        let mut scan_head = |h: &Head, lim: usize| {
            for (&id, slot) in ids.iter().zip(&mut best) {
                h.visit(id, lim, i64::MIN, hi, |p, late| {
                    if slot.as_ref().is_none_or(|old| old.ts < p.ts) {
                        *slot = Some(p.to_owned());
                    }
                    late
                });
            }
        };
        match locked_head {
            Some(h) => scan_head(h, h.len()),
            None => scan_head(&self.state.head.read(), self.state.limit),
        }
        for (_, h) in self.state.frozen.iter().rev() {
            let h = h.read();
            scan_head(&h, h.len());
        }
        let mut segs: Vec<_> = self
            .state
            .segments
            .iter()
            .chain(&self.state.boundary)
            .filter(|s| {
                s.part.min <= hi
                    && (ids.len() > 1 || s.present_ids_cached().is_none_or(|b| b.contains(ids[0])))
            })
            .collect();
        segs.sort_unstable_by_key(|s| std::cmp::Reverse(s.part.max));
        let (mut wanted, mut pos, mut out) = (Vec::new(), Vec::new(), Vec::<Vec<Point>>::new());
        for s in segs {
            wanted.clear();
            pos.clear();
            for (i, &id) in ids.iter().enumerate() {
                if best[i].as_ref().is_none_or(|p| p.ts < s.part.max) {
                    wanted.push(id);
                    pos.push(i);
                }
            }
            if wanted.is_empty() {
                break;
            }
            out.resize_with(wanted.len(), Vec::new);
            self.core.blocks.visit_pages(
                s,
                &wanted,
                (i64::MIN, hi),
                buf,
                &self.core.stats,
                &|| Ok(()),
                parallel,
                |page, _, ks, ks_len| {
                    decode_raw_page_points(
                        PageRef::from_cached(page),
                        &wanted,
                        ks,
                        ks_len,
                        (i64::MIN, hi),
                        &mut out,
                        true,
                    )
                },
            )?;
            for (&i, pts) in pos.iter().zip(&mut out) {
                if let Some(p) = pts.pop()
                    && best[i].as_ref().is_none_or(|q| p.ts > q.ts)
                {
                    best[i] = Some(p);
                }
                pts.clear();
            }
        }
        Ok(best)
    }

    pub fn histogram_previous(&self, ids: &[SeriesId], before: i64) -> Result<Vec<Option<Point>>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let (mut out, floor) = (self.previous(ids, before)?, self.retained(i64::MIN));
        for (&id, slot) in ids.iter().zip(&mut out) {
            let Some(p) = slot else { continue };
            if p.ts < floor {
                *slot = None;
            } else if p.as_ref().is_delta() {
                *slot = self.read(&[id], p.ts, p.ts)?.remove(0).pop();
            }
        }
        Ok(out)
    }

    pub(super) fn retained(&self, lo: i64) -> i64 {
        let r = self.config().raw_retention;
        let lo = lo.max(self.state.retained_from);
        if r.is_zero() {
            lo
        } else {
            lo.max(self.now.saturating_sub(r.as_millis() as i64))
        }
    }

    pub fn read(&self, ids: &[SeriesId], lo: i64, hi: i64) -> Result<Vec<Vec<Point>>> {
        self.accumulated(ids, self.retained(lo), hi)
    }

    pub(super) fn accumulated(
        &self,
        ids: &[SeriesId],
        lo: i64,
        hi: i64,
    ) -> Result<Vec<Vec<Point>>> {
        let mut rows = self.raw(ids, lo, hi)?;
        let deltas: Vec<_> = ids
            .iter()
            .zip(&rows)
            .enumerate()
            .filter_map(|(i, (&id, r))| {
                r.first()
                    .is_some_and(|p| p.as_ref().is_delta())
                    .then_some((i, id))
            })
            .collect();
        if deltas.is_empty() {
            return Ok(rows);
        }
        let dids: Vec<_> = deltas.iter().map(|&(_, id)| id).collect();
        let mut prefixes = match lo.checked_sub(1) {
            Some(before) => self.raw(&dids, i64::MIN, before)?,
            None => vec![Vec::new(); dids.len()],
        };
        let mut anchors = vec![Vec::new(); dids.len()];
        if let Some(b) = &self.state.boundary {
            b.collect(&dids, i64::MIN, hi, &mut anchors, &mut Buffers::default())?;
        }
        for (((idx, _), pref), mut anc) in deltas.into_iter().zip(&mut prefixes).zip(anchors) {
            super::selection::accumulate_delta_series(pref, anc.pop(), &mut rows[idx])?;
        }
        Ok(rows)
    }

    pub(super) fn raw_with(
        &self,
        ids: &[SeriesId],
        lo: i64,
        hi: i64,
        buf: &mut Buffers,
    ) -> Result<Vec<Vec<Point>>> {
        ensure!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "storage requires sorted, unique series"
        );
        let mut out = vec![Vec::<Point>::new(); ids.len()];
        if ids.is_empty() || lo > hi {
            return Ok(out);
        }
        for part in &self.state.segments {
            if part.part.max < lo || part.part.min > hi {
                continue;
            }
            self.core.blocks.visit_pages(
                part,
                ids,
                (lo, hi),
                buf,
                &self.core.stats,
                &|| Ok(()),
                true,
                |page, _, ks, ks_len| {
                    decode_raw_page_points(
                        PageRef::from_cached(page),
                        ids,
                        ks,
                        ks_len,
                        (lo, hi),
                        &mut out,
                        false,
                    )
                },
            )?;
        }
        for (_, head) in &self.state.frozen {
            let h = head.read();
            ids.iter()
                .zip(&mut out)
                .for_each(|(&id, row)| h.collect(id, h.len(), lo, hi, row));
        }
        {
            let h = self.state.head.read();
            ids.iter()
                .zip(&mut out)
                .for_each(|(&id, row)| h.collect(id, self.state.limit, lo, hi, row));
        }
        out.iter_mut()
            .filter(|r| !r.is_sorted_by_key(|p| p.ts))
            .for_each(|r| r.sort_unstable_by_key(|p| p.ts));
        Ok(out)
    }
}

#[cfg(test)]
#[test]
fn coalescing_prefixes_never_hides_a_write_from_an_older_snapshot() {
    let mut history = PrefixVersions::default();
    let ends = [i64::MIN, -1, 0, 4999, 5000, 42123, 220_000, i64::MAX];
    for (index, first) in (0..80)
        .map(|i| i * 5000)
        .chain([205_123, 42_123, 5000, -1, i64::MIN, i64::MAX])
        .enumerate()
    {
        let old = history.clone();
        let version = index as u64 + 1;
        history.change(first, version);
        for end in ends {
            assert!(history.through(end) >= old.through(end));
            if first <= end {
                assert_eq!(history.through(end), version);
            }
        }
    }
}
