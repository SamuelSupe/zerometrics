mod labels;

use super::{
    Core,
    head::Head,
    segment::{Buffers, Segment, decode_raw_page_points},
};
use crate::{
    catalog::Filter,
    model::{Point, SeriesId},
};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use std::sync::Arc;

// A snapshot keeps a bounded history of the last commit that could affect
// each prefix. A late write just behind the tip must not expire every older
// dashboard. Rounding down and coalescing old entries can only add misses.
#[derive(Default, Clone)]
pub(super) struct PrefixVersions {
    entries: [(i64, u64); 16],
    len: usize,
}

impl PrefixVersions {
    pub(super) fn change(&mut self, first: i64, version: u64) {
        let start = first.saturating_sub(first.rem_euclid(5_000));
        // The new commit supersedes all previously recorded versions at
        // and beyond its first point. Versions strictly increase with time.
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

#[derive(Clone)]
pub(super) struct Published {
    pub version: u64,
    // Within one epoch, no later commit can change a sample strictly
    // before this snapshot's boundary. Both move with the publication.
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

/// Immutable selection boundary shared by every selector of one PromQL query.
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
    pub fn overlaps_archive(&self, lo: i64, hi: i64) -> bool {
        self.state
            .segments
            .iter()
            .any(|s| s.part.max >= lo && s.part.min <= hi && !s.local())
    }
    // A float window reads only raw points. Require identical retained
    // bounds, a stable input prefix and no overlap with archived segments.
    // A reopen, repair or replacement always allocates a new core identity.
    pub fn window_stamp(&self, lo: i64, hi: i64) -> Option<(u64, u64)> {
        (self.core.replicated
            && hi < self.state.unchanged_before
            && self.retained(lo) == lo
            && !self.overlaps_archive(lo, hi))
        .then(|| (self.core.window_id, self.state.prefixes.through(hi)))
    }
    pub fn range_boundary(&self) -> Option<(u64, i64)> {
        // Retention and materialization can change independently of commits.
        let c = self.config();
        (c.raw_retention.is_zero() && c.tiers.is_empty())
            .then_some((self.state.range_epoch, self.state.unchanged_before))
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
    pub fn matching_with(
        &self,
        filters: &[crate::catalog::Matcher],
        matches: impl FnMut(usize, &str) -> bool,
    ) -> Vec<SeriesId> {
        self.core
            .catalog
            .read()
            .matching_with(filters, self.state.series, matches)
    }
    pub fn try_matching(
        &self,
        filters: &[crate::catalog::Matcher],
        limit: usize,
        matches: impl FnMut(usize, &str) -> bool,
        check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<SeriesId>> {
        if let Some(ha) = &self.config().cluster_ha
            && filters.iter().any(|f| f.name == ha.replica_label)
        {
            // Restrict by all other postings first. A real replica label on
            // an ungrouped metric remains visible to upstream matchers.
            let mut matches = matches;
            let mut check = check;
            let kept: Vec<_> = filters
                .iter()
                .enumerate()
                .filter(|(_, m)| m.name != ha.replica_label)
                .collect();
            let source: Vec<_> = kept.iter().map(|(_, m)| (*m).clone()).collect();
            let cat = self.core.catalog.read();
            let ids = cat.try_matching(
                &source,
                self.state.series,
                self.state.series,
                |i, v| matches(kept[i].0, v),
                &mut check,
            )?;
            let mut result = Vec::new();
            for (n, id) in ids.into_iter().enumerate() {
                if n % 512 == 0 {
                    check()?;
                }
                let key = cat.key(id);
                let value = if ha.source(&key).is_some() {
                    ""
                } else {
                    crate::model::label(&key, &ha.replica_label)
                };
                if filters
                    .iter()
                    .enumerate()
                    .filter(|(_, m)| m.name == ha.replica_label)
                    .all(|(i, m)| match m.op {
                        0 => m.value == value,
                        1 => m.value != value,
                        _ => matches(i, value),
                    })
                {
                    anyhow::ensure!(
                        result.len() < limit,
                        crate::storage::SelectionLimit::Series(limit)
                    );
                    result.push(id);
                }
            }
            return Ok(result);
        }
        self.core
            .catalog
            .read()
            .try_matching(filters, self.state.series, limit, matches, check)
    }
    pub fn matching(&self, filters: &[Filter]) -> Vec<SeriesId> {
        self.core
            .catalog
            .read()
            .matching(filters, self.state.series)
    }
    pub fn keys(&self, ids: &[u32]) -> Vec<Vec<u8>> {
        let catalog = self.core.catalog.read();
        ids.iter().map(|&id| catalog.key(id).to_vec()).collect()
    }

    pub fn raw(&self, ids: &[SeriesId], lo: i64, hi: i64) -> Result<Vec<Vec<Point>>> {
        self.raw_with(ids, lo, hi, &mut Buffers::for_snapshot(self))
    }

    /// One predecessor per series, including late inserts. Visit recent parts first.
    /// A newer part can prove that older files cannot contain a better candidate.
    pub(super) fn previous(&self, ids: &[SeriesId], before: i64) -> Result<Vec<Option<Point>>> {
        let Some(hi) = before.checked_sub(1) else {
            return Ok(vec![None; ids.len()]);
        };
        self.latest_through(ids, hi)
    }

    fn latest_through(&self, ids: &[SeriesId], hi: i64) -> Result<Vec<Option<Point>>> {
        ensure!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "storage requires sorted, unique series"
        );
        let mut best = vec![None; ids.len()];
        let mut scan_head = |h: &Head, limit: usize| {
            for (&id, slot) in ids.iter().zip(&mut best) {
                h.visit(id, limit, i64::MIN, hi, |p, late| {
                    if slot.as_ref().is_none_or(|old: &Point| old.ts < p.ts) {
                        *slot = Some(p.to_owned())
                    }
                    late
                });
            }
        };
        scan_head(&self.state.head.read(), self.state.limit);
        for (_, h) in self.state.frozen.iter().rev() {
            let h = h.read();
            scan_head(&h, h.len());
        }
        let mut segments: Vec<_> = self
            .state
            .segments
            .iter()
            .chain(&self.state.boundary)
            .filter(|s| s.part.min <= hi)
            .collect();
        segments.sort_unstable_by_key(|s| std::cmp::Reverse(s.part.max));
        let mut buf = Buffers::for_snapshot(self);
        let mut wanted = Vec::new();
        let mut positions = Vec::new();
        let mut out = Vec::<Vec<Point>>::new();
        for s in segments {
            wanted.clear();
            positions.clear();
            for (i, &id) in ids.iter().enumerate() {
                if best[i].as_ref().is_none_or(|p| p.ts < s.part.max) {
                    wanted.push(id);
                    positions.push(i);
                }
            }
            if wanted.is_empty() {
                break;
            }
            out.resize_with(wanted.len(), Vec::new);
            self.core.blocks.visit_pages(
                s,
                &wanted,
                i64::MIN,
                hi,
                &mut buf,
                &self.core.stats,
                &|| Ok(()),
                |page, _idx, ks, ks_len| {
                    decode_raw_page_points(
                        page.kind,
                        &page.raw,
                        page.series_count,
                        &wanted,
                        ks,
                        ks_len,
                        i64::MIN,
                        hi,
                        &mut out,
                        true,
                    )
                },
            )?;
            for (&i, points) in positions.iter().zip(&mut out) {
                if let Some(p) = points.pop()
                    && best[i].as_ref().is_none_or(|q| p.ts > q.ts)
                {
                    best[i] = Some(p);
                }
                points.clear();
            }
        }
        Ok(best)
    }

    /// Resolve the single latest sample for `id` while caller already holds `head` exclusively
    /// (deadlock-free lookup for sparse `PagedLast` resolution inside `Writer::commit`).
    pub(super) fn latest_for_write(
        &self,
        head: &Head,
        id: SeriesId,
        buf: &mut Buffers,
        scratch: &mut Vec<Point>,
    ) -> Result<Option<Point>> {
        let mut best: Option<Point> = None;
        head.visit(id, head.len(), i64::MIN, i64::MAX, |p, late| {
            if best.as_ref().is_none_or(|old| old.ts < p.ts) {
                best = Some(p.to_owned());
            }
            late
        });
        for (_, h) in self.state.frozen.iter().rev() {
            let h = h.read();
            h.visit(id, h.len(), i64::MIN, i64::MAX, |p, late| {
                if best.as_ref().is_none_or(|old| old.ts < p.ts) {
                    best = Some(p.to_owned());
                }
                late
            });
        }
        let mut segments: Vec<_> = self
            .state
            .segments
            .iter()
            .chain(&self.state.boundary)
            .filter(|s| s.present_ids_cached().is_none_or(|b| b.contains(id)))
            .collect();
        segments.sort_unstable_by_key(|s| std::cmp::Reverse(s.part.max));
        let ids = [id];
        for s in segments {
            if best.as_ref().is_some_and(|p| p.ts >= s.part.max) {
                break;
            }
            scratch.clear();
            self.core.blocks.visit_pages_seq(
                s,
                &ids,
                i64::MIN,
                i64::MAX,
                buf,
                &self.core.stats,
                &|| Ok(()),
                |page, _idx, ks, ks_len| {
                    decode_raw_page_points(
                        page.kind,
                        &page.raw,
                        page.series_count,
                        &ids,
                        ks,
                        ks_len,
                        i64::MIN,
                        i64::MAX,
                        std::slice::from_mut(scratch),
                        true,
                    )
                },
            )?;
            if let Some(p) = scratch.pop()
                && best.as_ref().is_none_or(|q| p.ts > q.ts)
            {
                best = Some(p);
            }
        }
        Ok(best)
    }

    pub fn histogram_previous(&self, ids: &[SeriesId], before: i64) -> Result<Vec<Option<Point>>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut out = self.previous(ids, before)?;
        let floor = self.retained(i64::MIN);
        for (&id, slot) in ids.iter().zip(&mut out) {
            let Some(point) = slot else { continue };
            if point.ts < floor {
                *slot = None;
            } else if point.as_ref().is_delta() {
                *slot = self.read(&[id], point.ts, point.ts)?.remove(0).pop();
            }
        }
        Ok(out)
    }

    pub(super) fn retained(&self, lo: i64) -> i64 {
        let retention = self.config().raw_retention;
        let lo = lo.max(self.state.retained_from);
        if retention.is_zero() {
            lo
        } else {
            lo.max(self.now.saturating_sub(retention.as_millis() as i64))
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
        let delta_ids: Vec<_> = ids
            .iter()
            .zip(&rows)
            .filter(|(_, r)| r.first().is_some_and(|p| p.as_ref().is_delta()))
            .map(|(&id, _)| id)
            .collect();
        if !delta_ids.is_empty() {
            let history = self.history(&delta_ids, hi)?;
            let mut next = history.into_iter();
            for row in &mut rows {
                if row.first().is_some_and(|p| p.as_ref().is_delta()) {
                    let mut full = next.next().context("missing delta history")?;
                    crate::delta::accumulate(&mut full)?;
                    let first = full.partition_point(|p| p.ts < lo);
                    *row = full.split_off(first);
                }
            }
        }
        Ok(rows)
    }

    pub(super) fn history(&self, ids: &[SeriesId], hi: i64) -> Result<Vec<Vec<Point>>> {
        let mut rows = self.raw(ids, i64::MIN, hi)?;
        if let Some(boundary) = &self.state.boundary {
            let mut prefix = vec![Vec::new(); ids.len()];
            boundary.collect(ids, i64::MIN, hi, &mut prefix, &mut Buffers::default())?;
            for (row, mut boundary) in rows.iter_mut().zip(prefix) {
                if let Some(old) = boundary.pop() {
                    row.insert(0, old);
                }
            }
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
                lo,
                hi,
                buf,
                &self.core.stats,
                &|| Ok(()),
                |page, _idx, ks, ks_len| {
                    decode_raw_page_points(
                        page.kind,
                        &page.raw,
                        page.series_count,
                        ids,
                        ks,
                        ks_len,
                        lo,
                        hi,
                        &mut out,
                        false,
                    )
                },
            )?;
        }
        for (_, head) in &self.state.frozen {
            let head = head.read();
            for (&id, row) in ids.iter().zip(&mut out) {
                head.collect(id, head.len(), lo, hi, row);
            }
        }
        {
            let head = self.state.head.read();
            for (&id, row) in ids.iter().zip(&mut out) {
                head.collect(id, self.state.limit, lo, hi, row);
            }
        }
        for row in &mut out {
            if !row.is_sorted_by_key(|p| p.ts) {
                row.sort_unstable_by_key(|p| p.ts)
            }
        }
        Ok(out)
    }

    #[doc(hidden)]
    pub fn rollup_window_count(&self, tier: &str) -> usize {
        self.state.rollups.get(tier).map_or(0, |m| m.len())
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
