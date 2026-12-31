//! Label-name, label-value, and series-presence metadata queries over a snapshot.
//!
//! Uses:
//! - Per-label-name presence `RoaringBitmap`s (`O(|label_names|)` for `/api/v1/labels`)
//! - Lazily-sorted value dictionaries with `O(K)` early-stop `limit=K` streaming
//! - Cost-based switching to direct `ValueId` key projection for selective `match[]`
//! - Direct `Postings` / `RoaringBitmap` selector matching without `Vec<SeriesId>` flattening
//! - Time-range & `limit` pruning BEFORE decoding series keys for `/api/v1/series`
use super::*;
use crate::{
    catalog::{Matcher, Postings, ValueId},
    model,
    storage::{
        head::Head,
        segment::{Buffers, Segment},
    },
};
use anyhow::{Result, ensure};
use hashbrown::HashSet;
use parking_lot::RwLock;
use roaring::RoaringBitmap;
use std::{borrow::Cow, collections::BTreeSet, ops::ControlFlow, sync::Arc};

type EmptySelector<'a> = (&'a [Matcher], fn(usize, &str) -> bool);

type Partitioned<'a> = (
    Cow<'a, RoaringBitmap>,
    Vec<&'a Segment>,
    Vec<(Arc<RwLock<Head>>, usize)>,
);

/// Effective posting filter for a metadata query over `[lo, hi]`.
enum MatchedSet<'a> {
    All,
    Posting(Cow<'a, Postings>),
}

impl<'a> MatchedSet<'a> {
    #[inline]
    fn is_empty(&self) -> bool {
        match self {
            Self::All => false,
            Self::Posting(p) => p.is_empty(),
        }
    }

    #[inline]
    fn len(&self, visible: usize) -> usize {
        match self {
            Self::All => visible,
            Self::Posting(p) => p.len().min(visible),
        }
    }

    fn into_bitmap(self, visible: usize) -> Option<RoaringBitmap> {
        match self {
            Self::All => None,
            Self::Posting(p) => Some(p.to_bitmap(visible)),
        }
    }
}

/// First ID `< visible` present in both `bmp` and `mask`, iterating the smaller bitmap.
fn first_bitmap_intersection(
    bmp: &RoaringBitmap,
    mask: &RoaringBitmap,
    visible: usize,
) -> Option<SeriesId> {
    if bmp.is_empty() || mask.is_empty() || visible == 0 {
        return None;
    }
    let max_id = (visible - 1).min(u32::MAX as usize) as u32;
    if bmp.len() <= mask.len() {
        bmp.iter()
            .take_while(|&id| id <= max_id)
            .find(|id| mask.contains(*id))
    } else {
        mask.iter()
            .take_while(|&id| id <= max_id)
            .find(|id| bmp.contains(*id))
    }
}

/// Check if a value `(first, many)` intersects `effective` (either `RoaringBitmap` or `Postings`).
#[inline]
fn value_intersects_posting(
    first: SeriesId,
    many: Option<&Postings>,
    filter: &Postings,
    visible: usize,
) -> bool {
    if visible == 0 || (first as usize) >= visible || filter.is_empty() {
        return false;
    }
    match filter {
        Postings::Large(bmp) => Postings::value_intersects_bitmap(first, many, bmp, visible),
        Postings::One(target) => {
            if *target == first {
                return true;
            }
            (*target as usize) < visible && many.is_some_and(|p| p.contains(*target))
        }
        Postings::Small(ids) => {
            if filter.contains(first) {
                return true;
            }
            let Some(p) = many else { return false };
            ids.iter()
                .copied()
                .take_while(|&id| (id as usize) < visible)
                .any(|id| p.contains(id))
        }
    }
}

/// True if `name_bmp` intersects `filter` below `visible`.
#[inline]
fn name_bitmap_intersects_posting(
    name_bmp: &RoaringBitmap,
    filter: &Postings,
    visible: usize,
) -> bool {
    if name_bmp.is_empty() || filter.is_empty() || visible == 0 {
        return false;
    }
    let max_id = (visible - 1).min(u32::MAX as usize) as u32;
    match filter {
        Postings::Large(bmp) => {
            if name_bmp.max().is_none_or(|m| m <= max_id) || bmp.max().is_none_or(|m| m <= max_id) {
                !name_bmp.is_disjoint(bmp)
            } else {
                name_bmp
                    .iter()
                    .take_while(|&id| id <= max_id)
                    .any(|id| bmp.contains(id))
            }
        }
        Postings::One(id) => *id <= max_id && name_bmp.contains(*id),
        Postings::Small(ids) => ids
            .iter()
            .copied()
            .take_while(|&id| id <= max_id)
            .any(|id| name_bmp.contains(id)),
    }
}

/// Direct `SeriesId` -> `ValueId` label extraction over a contained matched set.
/// Avoids scanning a huge value dictionary when `matched` is selective (`M * C_key < est_scan`).
fn collect_values_direct<'a>(
    cat: &'a crate::catalog::Catalog,
    name: &str,
    ids: impl Iterator<Item = SeriesId>,
    limit: usize,
    check: &impl Fn() -> Result<()>,
) -> Result<Vec<&'a str>> {
    let Some(nid) = cat.name_id(name) else {
        return Ok(Vec::new());
    };
    let mut seen: HashSet<ValueId, foldhash::fast::RandomState> =
        HashSet::with_hasher(foldhash::fast::RandomState::default());
    let mut vids: Vec<ValueId> = Vec::new();
    for (i, id) in ids.enumerate() {
        if i % 1024 == 0 {
            check()?;
        }
        if let Some(vid) = cat.series_label_value_id(id, nid)
            && seen.insert(vid)
        {
            vids.push(vid);
        }
    }
    let mut refs: Vec<&'a str> = vids.into_iter().map(|vid| cat.value_str(vid)).collect();
    if limit != 0 && refs.len() > limit {
        refs.select_nth_unstable(limit);
        refs.truncate(limit);
    }
    refs.sort_unstable();
    Ok(refs)
}

impl Snapshot {
    /// True if any rollup/derived tiers exist in this snapshot.
    #[inline]
    pub fn has_rollups(&self) -> bool {
        !self.state.rollups.is_empty()
    }

    pub fn present(&self, ids: &[SeriesId], lo: i64, hi: i64) -> Result<Vec<bool>> {
        ensure!(
            ids.windows(2).all(|w| w[0] < w[1]),
            "storage requires sorted, unique series"
        );
        let lo = self.retained(lo);
        if hi < lo || ids.is_empty() {
            return Ok(vec![false; ids.len()]);
        }
        let (contained, partial_segs, partial_heads) = self.partition_sources(lo, hi)?;
        let mut hits = vec![false; ids.len()];
        let mut remaining_ids = Vec::new();
        let mut remaining_pos = Vec::new();
        for (i, &id) in ids.iter().enumerate() {
            if contained.contains(id) {
                hits[i] = true;
            } else {
                remaining_ids.push(id);
                remaining_pos.push(i);
            }
        }
        if remaining_ids.is_empty() {
            return Ok(hits);
        }
        if !partial_heads.is_empty() {
            let mut next_ids = Vec::new();
            let mut next_pos = Vec::new();
            for (&id, &orig) in remaining_ids.iter().zip(&remaining_pos) {
                let mut found = false;
                for (h, bound) in &partial_heads {
                    if h.read().has_point_in(id, *bound, lo, hi) {
                        found = true;
                        break;
                    }
                }
                if found {
                    hits[orig] = true;
                } else {
                    next_ids.push(id);
                    next_pos.push(orig);
                }
            }
            remaining_ids = next_ids;
            remaining_pos = next_pos;
        }
        if !remaining_ids.is_empty() && !partial_segs.is_empty() {
            let mut sub_hits = vec![false; remaining_ids.len()];
            let mut buf = Buffers::for_snapshot(self);
            for s in &partial_segs {
                self.core.blocks.mark_present(
                    s,
                    &remaining_ids,
                    (lo, hi),
                    &mut sub_hits,
                    &mut buf,
                    &self.core.stats,
                )?;
                if sub_hits.iter().all(|&h| h) {
                    break;
                }
            }
            for (&orig, hit) in remaining_pos.iter().zip(sub_hits) {
                if hit {
                    hits[orig] = true;
                }
            }
        }
        Ok(hits)
    }

    fn partition_heads<'a>(
        &'a self,
        lo: i64,
        hi: i64,
        contained: &mut Option<Cow<'a, RoaringBitmap>>,
    ) -> Vec<(Arc<RwLock<Head>>, usize)> {
        let mut partial_heads = Vec::new();
        for (_, h) in &self.state.frozen {
            let guard = h.read();
            if guard.is_empty() || guard.max < lo || guard.min > hi {
                continue;
            }
            if guard.min >= lo && guard.max <= hi {
                let c = contained.get_or_insert_with(|| Cow::Owned(RoaringBitmap::new()));
                guard.extend_active_bitmap(guard.len(), c.to_mut());
            } else {
                let bound = guard.len();
                drop(guard);
                partial_heads.push((h.clone(), bound));
            }
        }
        if self.state.limit > 0 {
            let guard = self.state.head.read();
            if guard.max >= lo && guard.min <= hi {
                if guard.min >= lo && guard.max <= hi {
                    let c = contained.get_or_insert_with(|| Cow::Owned(RoaringBitmap::new()));
                    guard.extend_active_bitmap(self.state.limit, c.to_mut());
                } else {
                    drop(guard);
                    partial_heads.push((self.state.head.clone(), self.state.limit));
                }
            }
        }
        partial_heads
    }

    fn partition_sources(&self, lo: i64, hi: i64) -> Result<Partitioned<'_>> {
        let mut contained: Option<Cow<'_, RoaringBitmap>> = None;
        let mut partial_segs = Vec::new();
        for s in self.state.segments.iter().chain(&self.state.boundary) {
            if s.part.max < lo || s.part.min > hi {
                continue;
            }
            if s.part.min >= lo && s.part.max <= hi {
                let bmp = s.present_ids()?;
                match &mut contained {
                    None => contained = Some(Cow::Borrowed(bmp)),
                    Some(existing) => *existing.to_mut() |= bmp,
                }
            } else {
                partial_segs.push(s.as_ref());
            }
        }
        let partial_heads = self.partition_heads(lo, hi, &mut contained);
        Ok((
            contained.unwrap_or_else(|| Cow::Owned(RoaringBitmap::new())),
            partial_segs,
            partial_heads,
        ))
    }

    fn partition_sources_cached(&self, lo: i64, hi: i64) -> Option<Partitioned<'_>> {
        let mut contained: Option<Cow<'_, RoaringBitmap>> = None;
        let mut partial_segs = Vec::new();
        for s in self.state.segments.iter().chain(&self.state.boundary) {
            if s.part.max < lo || s.part.min > hi {
                continue;
            }
            if s.part.min >= lo && s.part.max <= hi {
                let bmp = s.present_ids_cached()?;
                match &mut contained {
                    None => contained = Some(Cow::Borrowed(bmp)),
                    Some(existing) => *existing.to_mut() |= bmp,
                }
            } else {
                partial_segs.push(s.as_ref());
            }
        }
        let partial_heads = self.partition_heads(lo, hi, &mut contained);
        Some((
            contained.unwrap_or_else(|| Cow::Owned(RoaringBitmap::new())),
            partial_segs,
            partial_heads,
        ))
    }

    fn build_partial_mask(
        partial_segs: &[&Segment],
        partial_heads: &[(Arc<RwLock<Head>>, usize)],
        matched_bmp: Option<&RoaringBitmap>,
        lo: i64,
        hi: i64,
    ) -> Result<RoaringBitmap> {
        let mut mask = RoaringBitmap::new();
        for s in partial_segs {
            mask |= s.overlapping_present_ids(lo, hi)?;
        }
        for (h, bound) in partial_heads {
            h.read().extend_active_bitmap(*bound, &mut mask);
        }
        if let Some(m) = matched_bmp {
            mask &= m;
        }
        Ok(mask)
    }

    fn probe_cached_ids(
        &self,
        probe_ids: &[SeriesId],
        partial_segs: &[&Segment],
        partial_heads: &[(Arc<RwLock<Head>>, usize)],
        lo: i64,
        hi: i64,
    ) -> Option<Vec<bool>> {
        let mut hits = vec![false; probe_ids.len()];
        if !partial_heads.is_empty() {
            for (h, bound) in partial_heads {
                let h = h.read();
                for (i, &id) in probe_ids.iter().enumerate() {
                    if !hits[i] && h.has_point_in(id, *bound, lo, hi) {
                        hits[i] = true;
                    }
                }
            }
        }
        if !partial_segs.is_empty() && hits.iter().any(|&h| !h) {
            for s in partial_segs {
                if !self.core.blocks.try_mark_present_cached(
                    s,
                    probe_ids,
                    lo,
                    hi,
                    &mut hits,
                    &self.core.stats,
                ) {
                    return None;
                }
                if hits.iter().all(|&h| h) {
                    break;
                }
            }
        }
        Some(hits)
    }

    fn probe_pending_candidates(
        &self,
        mut pending: Vec<(String, Vec<SeriesId>)>,
        partial_segs: &[&Segment],
        partial_heads: &[(Arc<RwLock<Head>>, usize)],
        (lo, hi): (i64, i64),
        found: &mut Vec<String>,
        check: &impl Fn() -> Result<()>,
    ) -> Result<()> {
        if pending.is_empty() {
            return Ok(());
        }
        if !partial_heads.is_empty() {
            let mut head_ids = RoaringBitmap::new();
            for (h, bound) in partial_heads {
                h.read().extend_active_bitmap(*bound, &mut head_ids);
            }
            if !head_ids.is_empty() {
                let mut still = Vec::with_capacity(pending.len());
                for (val, ids) in pending {
                    check()?;
                    let mut hit = false;
                    for &id in &ids {
                        if !head_ids.contains(id) {
                            continue;
                        }
                        if partial_heads
                            .iter()
                            .any(|(h, bound)| h.read().has_point_in(id, *bound, lo, hi))
                        {
                            hit = true;
                            break;
                        }
                    }
                    if hit {
                        found.push(val);
                    } else {
                        still.push((val, ids));
                    }
                }
                pending = still;
            }
        }
        if pending.is_empty() || partial_segs.is_empty() {
            return Ok(());
        }
        let mut seg_union = RoaringBitmap::new();
        for s in partial_segs {
            seg_union |= s.overlapping_present_ids(lo, hi)?;
        }
        let mut active: Vec<(String, Vec<SeriesId>, usize)> = Vec::new();
        for (val, mut ids) in pending {
            ids.retain(|id| seg_union.contains(*id));
            if !ids.is_empty() {
                active.push((val, ids, 0));
            }
        }
        let mut take = 1usize;
        let mut buf = Buffers::for_snapshot(self);
        while !active.is_empty() {
            check()?;
            let mut probes: Vec<SeriesId> = Vec::new();
            for (_, ids, off) in &active {
                let end = (*off + take).min(ids.len());
                probes.extend_from_slice(&ids[*off..end]);
            }
            probes.sort_unstable();
            probes.dedup();
            if probes.is_empty() {
                break;
            }
            let mut hits = vec![false; probes.len()];
            for s in partial_segs {
                check()?;
                self.core.blocks.mark_present(
                    s,
                    &probes,
                    (lo, hi),
                    &mut hits,
                    &mut buf,
                    &self.core.stats,
                )?;
                if hits.iter().all(|&h| h) {
                    break;
                }
            }
            let mut next_active = Vec::new();
            for (val, ids, off) in active {
                let end = (off + take).min(ids.len());
                let matched = ids[off..end]
                    .iter()
                    .any(|id| probes.binary_search(id).is_ok_and(|pos| hits[pos]));
                if matched {
                    found.push(val);
                } else if end < ids.len() {
                    next_active.push((val, ids, end));
                }
            }
            active = next_active;
            take = (take * 4).min(1024);
        }
        Ok(())
    }

    fn probe_fast_representatives(
        &self,
        fast_probes: Vec<(String, SeriesId, bool)>,
        partial_segs: &[&Segment],
        partial_heads: &[(Arc<RwLock<Head>>, usize)],
        (lo, hi): (i64, i64),
        found: &mut Vec<String>,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<(String, SeriesId)>> {
        if fast_probes.is_empty() {
            return Ok(Vec::new());
        }
        let mut probe_ids: Vec<SeriesId> = fast_probes.iter().map(|(_, id, _)| *id).collect();
        probe_ids.sort_unstable();
        probe_ids.dedup();
        let mut hits = vec![false; probe_ids.len()];
        if !partial_heads.is_empty() {
            for (h, bound) in partial_heads {
                check()?;
                let h = h.read();
                for (i, &id) in probe_ids.iter().enumerate() {
                    if !hits[i] && h.has_point_in(id, *bound, lo, hi) {
                        hits[i] = true;
                    }
                }
            }
        }
        if !partial_segs.is_empty() && hits.iter().any(|&h| !h) {
            let mut buf = Buffers::for_snapshot(self);
            for s in partial_segs {
                check()?;
                self.core.blocks.mark_present(
                    s,
                    &probe_ids,
                    (lo, hi),
                    &mut hits,
                    &mut buf,
                    &self.core.stats,
                )?;
                if hits.iter().all(|&h| h) {
                    break;
                }
            }
        }
        let mut missed = Vec::new();
        for (val, rep_id, has_more) in fast_probes {
            let ok = probe_ids.binary_search(&rep_id).is_ok_and(|pos| hits[pos]);
            if ok {
                found.push(val);
            } else if has_more {
                missed.push((val, rep_id));
            }
        }
        Ok(missed)
    }

    /// Evaluate a slice of `match[]` selectors against `cat` without flattening
    /// large `RoaringBitmap` postings into `Vec<SeriesId>`.
    fn eval_selectors_in_catalog<'a, F>(
        &self,
        cat: &'a crate::catalog::Catalog,
        selectors: &[(&[Matcher], F)],
        check: &impl Fn() -> Result<()>,
    ) -> Result<MatchedSet<'a>>
    where
        F: Fn(usize, &str) -> bool,
    {
        if selectors.is_empty() {
            return Ok(MatchedSet::All);
        }
        let visible = self.state.series;
        if let Some(ha) = self.config().cluster_ha.as_ref()
            && selectors
                .iter()
                .any(|(ms, _)| ms.iter().any(|m| m.name == ha.replica_label))
        {
            // Preserve exact HA replica filtering directly against the already-borrowed `cat`
            // (never re-acquiring `self.core.catalog.read()`).
            let mut ids = Vec::new();
            for (ms, f) in selectors {
                if !ms.iter().any(|m| m.name == ha.replica_label) {
                    ids.extend(cat.try_matching(ms, visible, visible, |i, v| f(i, v), check)?);
                    continue;
                }
                let kept: Vec<(usize, &Matcher)> = ms
                    .iter()
                    .enumerate()
                    .filter(|(_, m)| m.name != ha.replica_label)
                    .collect();
                let source: Vec<Matcher> = kept.iter().map(|(_, m)| (*m).clone()).collect();
                let cand =
                    cat.try_matching(&source, visible, visible, |i, v| f(kept[i].0, v), check)?;
                for (n, id) in cand.into_iter().enumerate() {
                    if n % 512 == 0 {
                        check()?;
                    }
                    let key = cat.key(id);
                    let value = if ha.source(&key).is_some() {
                        ""
                    } else {
                        crate::model::label(&key, &ha.replica_label)
                    };
                    if ms
                        .iter()
                        .enumerate()
                        .filter(|(_, m)| m.name == ha.replica_label)
                        .all(|(i, m)| match m.op {
                            0 => m.value == value,
                            1 => m.value != value,
                            _ => f(i, value),
                        })
                    {
                        ids.push(id);
                    }
                }
            }
            ids.sort_unstable();
            ids.dedup();
            return Ok(MatchedSet::Posting(Cow::Owned(Postings::from_sorted_ids(
                ids,
            ))));
        }
        if selectors.len() == 1 {
            let (ms, f) = &selectors[0];
            let p = cat.try_matching_postings(ms, visible, |i, v| f(i, v), check)?;
            return Ok(MatchedSet::Posting(p));
        }
        let mut sets: Vec<Cow<'a, Postings>> = Vec::with_capacity(selectors.len());
        for (ms, f) in selectors {
            let p = cat.try_matching_postings(ms, visible, |i, v| f(i, v), check)?;
            if !p.is_empty() {
                sets.push(p);
            }
        }
        if sets.is_empty() {
            return Ok(MatchedSet::Posting(Cow::Owned(Postings::Small(Vec::new()))));
        }
        Ok(MatchedSet::Posting(Postings::union(sets)))
    }

    /// Cost-based contained-window value extraction with sorted early-stop `limit=K`
    /// and automatic switch to direct `ValueId` lookup when `matched` is selective.
    #[allow(clippy::too_many_arguments)]
    fn contained_label_values_refs<'a>(
        cat: &'a crate::catalog::Catalog,
        name: &str,
        matched: &MatchedSet<'a>,
        contained: &RoaringBitmap,
        all_visible: bool,
        visible: usize,
        limit: usize,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<&'a str>> {
        let total_values = cat.label_value_count(name);
        if total_values == 0 || matched.is_empty() {
            return Ok(Vec::new());
        }
        let effective_limit = if limit == 0 { usize::MAX } else { limit };

        // Compute the effective SeriesId filter without cloning bitmaps whenever possible.
        let owned_effective: Option<Postings>;
        let filter: Option<&Postings> = match (all_visible, matched) {
            (true, MatchedSet::All) => None, // Every series < visible is included!
            (true, MatchedSet::Posting(p)) => Some(p.as_ref()),
            (false, MatchedSet::All) => {
                let mut bmp = contained.clone();
                bmp.remove_run_compression();
                owned_effective = Some(Postings::Large(Box::new(bmp)));
                owned_effective.as_ref()
            }
            (false, MatchedSet::Posting(p)) => {
                let mut bmp = p.to_bitmap(visible);
                bmp &= contained;
                if bmp.is_empty() {
                    return Ok(Vec::new());
                }
                bmp.remove_run_compression();
                owned_effective = Some(Postings::Large(Box::new(bmp)));
                owned_effective.as_ref()
            }
        };

        // Fast unfiltered all-visible path: stream first `K` sorted values with ZERO bitmap probes.
        let Some(filter) = filter else {
            let cap = if limit == 0 {
                total_values
            } else {
                limit.min(total_values)
            };
            let mut refs = Vec::with_capacity(cap.min(65_536));
            let mut idx = 0usize;
            let _ = cat.try_for_each_label_value_sorted(name, |val, first, _many| {
                if idx.is_multiple_of(1024) {
                    check()?;
                }
                idx += 1;
                if (first as usize) < visible {
                    refs.push(val);
                    if refs.len() >= effective_limit {
                        return Ok(ControlFlow::Break(()));
                    }
                }
                Ok(ControlFlow::Continue(()))
            })?;
            return Ok(refs);
        };

        // Cost-based switch: compare direct scan of `M` matched SeriesIds (`M * C_key`)
        // vs expected sorted dictionary scan (`est_scan * C_post`) using `name_postings.len()`.
        let m = filter.len();
        let n_label = cat
            .label_name_postings(name)
            .map_or(total_values as u64, RoaringBitmap::len)
            .max(1);
        let est_scan: usize = if limit == 0 || m < limit {
            total_values
        } else {
            ((limit as u64).saturating_mul(n_label) / (m as u64).max(1)).min(total_values as u64)
                as usize
        };
        if m.saturating_mul(4) < est_scan {
            return collect_values_direct(
                cat,
                name,
                filter.iter().take_while(|&id| (id as usize) < visible),
                limit,
                check,
            );
        }

        // Strategy 1: Sorted value dictionary streaming with instant O(K) early-stop and
        // worst-case skew fallback if scanning exceeds `m * 4` on a moderate `m`.
        let cap = if limit == 0 {
            total_values.min(m)
        } else {
            limit.min(total_values)
        };
        let mut refs = Vec::with_capacity(cap.min(65_536));
        let skew_abort = if m <= 65_536 && limit != 0 {
            m.saturating_mul(4).max(4_096)
        } else {
            usize::MAX
        };
        let mut scanned = 0usize;
        let flow = cat.try_for_each_label_value_sorted(name, |val, first, many| {
            if scanned.is_multiple_of(1024) {
                check()?;
            }
            scanned += 1;
            if scanned > skew_abort {
                return Ok(ControlFlow::Break(true));
            }
            if (first as usize) < visible && value_intersects_posting(first, many, filter, visible)
            {
                refs.push(val);
                if refs.len() >= effective_limit {
                    return Ok(ControlFlow::Break(false));
                }
            }
            Ok(ControlFlow::Continue(()))
        })?;
        if matches!(flow, ControlFlow::Break(true)) {
            return collect_values_direct(
                cat,
                name,
                filter.iter().take_while(|&id| (id as usize) < visible),
                limit,
                check,
            );
        }
        Ok(refs)
    }

    #[allow(clippy::too_many_arguments)]
    fn label_values_vec_limited(
        &self,
        name: &str,
        matched: Option<&[SeriesId]>,
        matched_bmp_pre: Option<RoaringBitmap>,
        lo: i64,
        hi: i64,
        limit: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut found = Vec::new();
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(found);
        }
        let ha_replica = self
            .config()
            .cluster_ha
            .as_ref()
            .filter(|ha| ha.replica_label == name);
        // Small explicit match[] sets (or HA stripped replica label) can be checked directly
        // via `series_label_value_id` without copying full raw keys.
        if let Some(ids) = matched
            && (ids.len() <= 4096 || ha_replica.is_some())
        {
            if ids.is_empty() {
                return Ok(found);
            }
            let mut seen = BTreeSet::new();
            for batch in ids.chunks(1024) {
                check()?;
                let present = self.present(batch, lo, hi)?;
                let cat = self.core.catalog.read();
                let nid = cat.name_id(name);
                for (&id, ok) in batch.iter().zip(present) {
                    if !ok {
                        continue;
                    }
                    if let Some(ha) = ha_replica
                        && ha.source(&cat.key(id)).is_some()
                    {
                        continue;
                    }
                    if let Some(nid) = nid
                        && let Some(vid) = cat.series_label_value_id(id, nid)
                    {
                        let v = cat.value_str(vid);
                        if !v.is_empty() && !seen.contains(v) {
                            seen.insert(v.to_owned());
                        }
                    }
                }
            }
            let mut out: Vec<String> = seen.into_iter().collect();
            if limit != 0 && out.len() > limit {
                out.truncate(limit);
            }
            return Ok(out);
        }
        let (mut contained, partial_segs, partial_heads) = self.partition_sources(lo, hi)?;
        let matched_bmp = match matched_bmp_pre {
            Some(b) => Some(b),
            None => matched
                .map(|ids| {
                    RoaringBitmap::from_sorted_iter(ids.iter().copied())
                        .map_err(|_| anyhow::anyhow!("matched series must be sorted and unique"))
                })
                .transpose()?,
        };
        if let Some(m) = &matched_bmp
            && !contained.is_empty()
        {
            *contained.to_mut() &= m;
        }
        // Avoid roaring::IntervalStore bit-by-bit `is_disjoint_bitmap` scans when
        // segment `present_ids()` bitmaps contain run-compressed containers.
        if !contained.is_empty() {
            contained.to_mut().remove_run_compression();
        }
        let visible = self.state.series;
        let has_partial = !partial_segs.is_empty() || !partial_heads.is_empty();
        let contained_all_visible = ha_replica.is_none()
            && matched_bmp.is_none()
            && contained.len() == visible as u64
            && contained.max() == Some((visible - 1) as u32);

        // Pure contained window with no HA: use sorted early-stop / cost-based direct scan!
        if !has_partial && ha_replica.is_none() {
            let cat = self.core.catalog.read();
            let mset = match matched_bmp {
                None => MatchedSet::All,
                Some(b) => MatchedSet::Posting(Cow::Owned(Postings::Large(Box::new(b)))),
            };
            let refs = Self::contained_label_values_refs(
                &cat,
                name,
                &mset,
                &contained,
                contained_all_visible,
                visible,
                limit,
                &check,
            )?;
            return Ok(refs.into_iter().map(str::to_owned).collect());
        }

        let head_bound = partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0);
        let mut partial_mask: Option<RoaringBitmap> = if has_partial && ha_replica.is_some() {
            Some(Self::build_partial_mask(
                &partial_segs,
                &partial_heads,
                matched_bmp.as_ref(),
                lo,
                hi,
            )?)
        } else {
            None
        };
        let mut pending: Vec<(String, Vec<SeriesId>)> = Vec::new();
        let mut fast_probes: Vec<(String, SeriesId, bool)> = Vec::new();
        let mut need_mask_vals: Vec<String> = Vec::new();
        let effective_limit = if limit == 0 { usize::MAX } else { limit };
        {
            let cat = self.core.catalog.read();
            let mut idx = 0usize;
            // Iterate in sorted order so we can stop as soon as we have collected `limit`
            // confirmed contained values when `fast_probes` and `need_mask_vals` are empty!
            let _ = cat.try_for_each_label_value_sorted(name, |val, first, many| {
                if idx.is_multiple_of(1024) {
                    check()?;
                }
                idx += 1;
                if (first as usize) >= visible {
                    return Ok(ControlFlow::<()>::Continue(()));
                }
                if let Some(ha) = ha_replica {
                    let pmask = partial_mask.as_ref();
                    let mut cands = Vec::new();
                    let mut ok_contained = false;
                    let mut visit_id = |id: SeriesId| -> bool {
                        if let Some(m) = &matched_bmp
                            && !m.contains(id)
                        {
                            return false;
                        }
                        if ha.source(&cat.key(id)).is_some() {
                            return false;
                        }
                        if contained.contains(id) {
                            ok_contained = true;
                            return true;
                        }
                        if has_partial && pmask.is_some_and(|pm| pm.contains(id)) {
                            cands.push(id);
                        }
                        false
                    };
                    if let Some(postings) = many {
                        for id in postings.iter().take_while(|&id| (id as usize) < visible) {
                            if visit_id(id) {
                                break;
                            }
                        }
                    } else {
                        visit_id(first);
                    }
                    if ok_contained {
                        found.push(val.to_owned());
                    } else if !cands.is_empty() {
                        pending.push((val.to_owned(), cands));
                    }
                    return Ok(ControlFlow::Continue(()));
                }
                if contained_all_visible
                    || Postings::value_intersects_bitmap(first, many, &contained, visible)
                {
                    found.push(val.to_owned());
                    // Since iteration is strictly sorted, once `found.len() >= effective_limit`,
                    // no later value in the dictionary can ever enter the top-K lex prefix!
                    if found.len() >= effective_limit {
                        return Ok(ControlFlow::Break(()));
                    }
                } else if has_partial {
                    let first_allowed = matched_bmp.as_ref().is_none_or(|m| m.contains(first));
                    let first_in_partial = first_allowed
                        && ((first as usize) < head_bound
                            || partial_segs
                                .iter()
                                .any(|s| s.has_overlapping_page(first, lo, hi)));
                    if first_in_partial {
                        fast_probes.push((val.to_owned(), first, many.is_some()));
                    } else if many.is_some() {
                        need_mask_vals.push(val.to_owned());
                    }
                }
                Ok(ControlFlow::Continue(()))
            })?;
        }
        if !need_mask_vals.is_empty() {
            let mask = match &partial_mask {
                Some(m) => m,
                None => partial_mask.insert(Self::build_partial_mask(
                    &partial_segs,
                    &partial_heads,
                    matched_bmp.as_ref(),
                    lo,
                    hi,
                )?),
            };
            let cat = self.core.catalog.read();
            for val in need_mask_vals {
                check()?;
                if let Some(postings) = cat.label_postings(name, &val)
                    && let Some(rep_id) = postings.first_masked(mask, visible)
                {
                    fast_probes.push((val, rep_id, postings.len() > 1));
                }
            }
        }
        let missed = self.probe_fast_representatives(
            fast_probes,
            &partial_segs,
            &partial_heads,
            (lo, hi),
            &mut found,
            &check,
        )?;
        if !missed.is_empty() {
            let mask = match &partial_mask {
                Some(m) => m,
                None => partial_mask.insert(Self::build_partial_mask(
                    &partial_segs,
                    &partial_heads,
                    matched_bmp.as_ref(),
                    lo,
                    hi,
                )?),
            };
            let cat = self.core.catalog.read();
            for (val, rep_id) in missed {
                check()?;
                if let Some(postings) = cat.label_postings(name, &val) {
                    let mut cands = Vec::new();
                    postings.collect_masked(mask, visible, &mut cands);
                    cands.retain(|&id| id != rep_id);
                    if !cands.is_empty() {
                        pending.push((val, cands));
                    }
                }
            }
        }
        self.probe_pending_candidates(
            pending,
            &partial_segs,
            &partial_heads,
            (lo, hi),
            &mut found,
            &check,
        )?;
        found.sort_unstable();
        found.dedup();
        if limit != 0 && found.len() > limit {
            found.truncate(limit);
        }
        Ok(found)
    }

    /// Exact distinct values for `name` present in `[lo, hi]` (optionally restricted to `matched`
    /// sorted unique series IDs).
    pub fn label_values(
        &self,
        name: &str,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        check: impl Fn() -> Result<()>,
    ) -> Result<BTreeSet<String>> {
        Ok(self
            .label_values_vec_limited(name, matched, None, lo, hi, 0, check)?
            .into_iter()
            .collect())
    }

    /// Direct SIMD JSON encoding for `/api/v1/label/<name>/values` without intermediate
    /// `BTreeSet` or `serde_json::Value` allocations. Supports both unfiltered and `matched`
    /// queries on the zero-`String`-allocation sorted early-stop path.
    #[allow(clippy::too_many_arguments)]
    pub fn label_values_json(
        &self,
        name: &str,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        limit: usize,
        extra_derived: &[Vec<u8>],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<u8>> {
        let lo_ret = self.retained(lo);
        let has_derived_names =
            matched.is_none() && name == model::NAME && !self.state.rollups.is_empty();
        if (hi < lo_ret || self.state.series == 0) && extra_derived.is_empty() && !has_derived_names
        {
            return Ok(b"{\"status\":\"success\",\"data\":[]}".to_vec());
        }
        let ha_replica = self
            .config()
            .cluster_ha
            .as_ref()
            .filter(|ha| ha.replica_label == name);
        // Zero-String-allocation sorted early-stop fast path for contained windows
        // (now enabled BOTH with and without `match[]`!).
        if ha_replica.is_none() && extra_derived.is_empty() && !has_derived_names {
            let (contained, partial_segs, partial_heads) = self.partition_sources(lo_ret, hi)?;
            if partial_segs.is_empty() && partial_heads.is_empty() {
                let visible = self.state.series;
                let all_visible = contained.len() == visible as u64
                    && contained.max() == Some((visible - 1) as u32);
                let matched_set = match matched {
                    None => MatchedSet::All,
                    Some(ids) => {
                        let p = Postings::from_sorted_ids(ids.to_vec());
                        MatchedSet::Posting(Cow::Owned(p))
                    }
                };
                let cat = self.core.catalog.read();
                let refs = Self::contained_label_values_refs(
                    &cat,
                    name,
                    &matched_set,
                    &contained,
                    all_visible,
                    visible,
                    limit,
                    &check,
                )?;
                return Ok(encode_json_str_list(refs, limit, true));
            }
        }
        let early_limit = if !has_derived_names && extra_derived.is_empty() {
            limit
        } else {
            0
        };
        let mut values =
            self.label_values_vec_limited(name, matched, None, lo, hi, early_limit, check)?;
        if has_derived_names {
            values.extend(self.derived_names());
        }
        for key in extra_derived {
            let v = model::label(key, name);
            if !v.is_empty() {
                values.push(v.to_owned());
            }
        }
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let sorted = !has_derived_names && extra_derived.is_empty();
        Ok(encode_json_str_list(refs, limit, sorted))
    }

    /// Blocking-thread `/api/v1/label/<name>/values` with direct selector-to-posting
    /// evaluation (zero `RoaringBitmap -> Vec<SeriesId> -> RoaringBitmap` roundtrip!).
    #[allow(clippy::too_many_arguments)]
    pub fn label_values_matching_json<F>(
        &self,
        name: &str,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
        extra_derived: &[Vec<u8>],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<u8>>
    where
        F: Fn(usize, &str) -> bool,
    {
        let lo_ret = self.retained(lo);
        let has_derived_names =
            selectors.is_empty() && name == model::NAME && !self.state.rollups.is_empty();
        if (hi < lo_ret || self.state.series == 0) && extra_derived.is_empty() && !has_derived_names
        {
            return Ok(b"{\"status\":\"success\",\"data\":[]}".to_vec());
        }
        let ha_replica = self
            .config()
            .cluster_ha
            .as_ref()
            .filter(|ha| ha.replica_label == name);
        let visible = self.state.series;
        if ha_replica.is_none() && extra_derived.is_empty() && !has_derived_names {
            let (contained, partial_segs, partial_heads) = self.partition_sources(lo_ret, hi)?;
            if partial_segs.is_empty() && partial_heads.is_empty() {
                let all_visible = contained.len() == visible as u64
                    && contained.max() == Some((visible - 1) as u32);
                let cat = self.core.catalog.read();
                let matched_set = self.eval_selectors_in_catalog(&cat, selectors, &check)?;
                let refs = Self::contained_label_values_refs(
                    &cat,
                    name,
                    &matched_set,
                    &contained,
                    all_visible,
                    visible,
                    limit,
                    &check,
                )?;
                return Ok(encode_json_str_list(refs, limit, true));
            }
        }
        let matched_bmp = if selectors.is_empty() {
            None
        } else {
            let cat = self.core.catalog.read();
            let set = self.eval_selectors_in_catalog(&cat, selectors, &check)?;
            set.into_bitmap(visible)
        };
        let early_limit = if !has_derived_names && extra_derived.is_empty() {
            limit
        } else {
            0
        };
        let mut values = if let Some(bmp) = matched_bmp {
            if bmp.is_empty() {
                Vec::new()
            } else if bmp.len() <= 4096 || ha_replica.is_some() {
                let ids: Vec<SeriesId> = bmp.iter().collect();
                self.label_values_vec_limited(name, Some(&ids), None, lo, hi, early_limit, check)?
            } else {
                self.label_values_vec_limited(name, None, Some(bmp), lo, hi, early_limit, check)?
            }
        } else {
            self.label_values_vec_limited(name, None, None, lo, hi, early_limit, check)?
        };
        if has_derived_names {
            values.extend(self.derived_names());
        }
        for key in extra_derived {
            let v = model::label(key, name);
            if !v.is_empty() {
                values.push(v.to_owned());
            }
        }
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        let sorted = !has_derived_names && extra_derived.is_empty();
        Ok(encode_json_str_list(refs, limit, sorted))
    }

    /// Strictly non-blocking in-memory fast path for unfiltered `/api/v1/label/<name>/values`.
    pub fn try_fast_label_values_json(
        &self,
        name: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        let empty: &[EmptySelector<'_>] = &[];
        self.try_fast_label_values_matching_json(name, empty, lo, hi, limit)
    }

    /// Strictly non-blocking in-memory fast path for `/api/v1/label/<name>/values`,
    /// supporting BOTH unfiltered and `match[]`-filtered requests when sorted order is
    /// ready and no disk I/O is required.
    pub fn try_fast_label_values_matching_json<F>(
        &self,
        name: &str,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>>
    where
        F: Fn(usize, &str) -> bool,
    {
        if self.config().cluster_ha.is_some() {
            return Ok(None);
        }
        if !self.state.rollups.is_empty() && (name == model::NAME || !selectors.is_empty()) {
            return Ok(None);
        }
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(Some(b"{\"status\":\"success\",\"data\":[]}".to_vec()));
        }
        let Some((contained, partial_segs, partial_heads)) = self.partition_sources_cached(lo, hi)
        else {
            return Ok(None);
        };
        let visible = self.state.series;
        let all_visible =
            contained.len() == visible as u64 && contained.max() == Some((visible - 1) as u32);
        let has_partial = !partial_segs.is_empty() || !partial_heads.is_empty();

        // Contained window fast path: safe inline if value count <= 2048 OR (limit <= 4096 and
        // sorted dictionary is already ready, so no blocking parallel sort occurs on async thread).
        if !has_partial {
            let cat = self.core.catalog.read();
            let count = cat.label_value_count(name);
            let sorted_ok =
                count <= 2_048 || (limit != 0 && limit <= 4_096 && cat.is_label_sorted_ready(name));
            if !sorted_ok {
                // Also allow tiny selective `match[]` queries via direct ValueId scan!
                if selectors.is_empty() {
                    return Ok(None);
                }
                // Avoid heavy regex evaluation inline on async thread if high-card selector.
                if selectors.iter().any(|(ms, _)| ms.iter().any(|m| m.op >= 2)) {
                    return Ok(None);
                }
                let matched = self.eval_selectors_in_catalog(&cat, selectors, &|| Ok(()))?;
                if matched.len(visible) > 2_048 {
                    return Ok(None);
                }
                let refs = Self::contained_label_values_refs(
                    &cat,
                    name,
                    &matched,
                    &contained,
                    all_visible,
                    visible,
                    limit,
                    &|| Ok(()),
                )?;
                return Ok(Some(encode_json_str_list(refs, limit, true)));
            }
            // Don't run heavy unindexed regex scans on the Tokio async thread.
            if selectors.iter().any(|(ms, _)| ms.iter().any(|m| m.op >= 2)) {
                return Ok(None);
            }
            let matched = self.eval_selectors_in_catalog(&cat, selectors, &|| Ok(()))?;
            let refs = Self::contained_label_values_refs(
                &cat,
                name,
                &matched,
                &contained,
                all_visible,
                visible,
                limit,
                &|| Ok(()),
            )?;
            return Ok(Some(encode_json_str_list(refs, limit, true)));
        }

        // Partial window fast path (only for small unfiltered sets with cached PageStamps).
        if !selectors.is_empty() {
            return Ok(None);
        }
        let head_bound = partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0);
        let mut found_owned: Vec<String> = Vec::new();
        let mut fast_probes: Vec<(String, SeriesId, bool)> = Vec::new();
        {
            let cat = self.core.catalog.read();
            let count = cat.label_value_count(name);
            if count > 2048 {
                return Ok(None);
            }
            let mut need_fallback = false;
            let _ = cat.try_for_each_label_value_sorted(name, |val, first, many| {
                if (first as usize) >= visible {
                    return Ok(ControlFlow::Continue(()));
                }
                if all_visible
                    || Postings::value_intersects_bitmap(first, many, &contained, visible)
                {
                    found_owned.push(val.to_owned());
                } else {
                    let first_in_partial = (first as usize) < head_bound
                        || partial_segs
                            .iter()
                            .any(|s| s.has_overlapping_page(first, lo, hi));
                    if first_in_partial {
                        fast_probes.push((val.to_owned(), first, many.is_some()));
                    } else if many.is_some() {
                        need_fallback = true;
                        return Ok(ControlFlow::Break(()));
                    }
                }
                Ok(ControlFlow::Continue(()))
            })?;
            if need_fallback {
                return Ok(None);
            }
        }
        if !fast_probes.is_empty() {
            let mut probe_ids: Vec<SeriesId> = fast_probes.iter().map(|(_, id, _)| *id).collect();
            probe_ids.sort_unstable();
            probe_ids.dedup();
            let Some(hits) =
                self.probe_cached_ids(&probe_ids, &partial_segs, &partial_heads, lo, hi)
            else {
                return Ok(None);
            };
            for (val, rep_id, has_more) in fast_probes {
                let ok = probe_ids.binary_search(&rep_id).is_ok_and(|pos| hits[pos]);
                if ok {
                    found_owned.push(val);
                } else if has_more {
                    return Ok(None);
                }
            }
        }
        let refs: Vec<&str> = found_owned.iter().map(String::as_str).collect();
        Ok(Some(encode_json_str_list(refs, limit, false)))
    }

    /// O(|label_names|) label name resolution using per-label-name presence `RoaringBitmap`s.
    fn label_names_vec_with_bmp(
        &self,
        matched: Option<&[SeriesId]>,
        matched_bmp_pre: Option<RoaringBitmap>,
        lo: i64,
        hi: i64,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<String>> {
        let mut found = Vec::new();
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(found);
        }
        let ha = self.config().cluster_ha.as_ref();
        if let Some(ids) = matched
            && ids.len() <= 256
        {
            if ids.is_empty() {
                return Ok(found);
            }
            let mut seen = BTreeSet::new();
            for batch in ids.chunks(256) {
                check()?;
                let present = self.present(batch, lo, hi)?;
                let cat = self.core.catalog.read();
                for (&id, ok) in batch.iter().zip(present) {
                    if !ok {
                        continue;
                    }
                    if let Some(h) = ha {
                        let key = cat.key(id);
                        let strip = h.source(&key).map(|_| h.replica_label.as_str());
                        for (k, _) in model::labels(&key) {
                            if strip == Some(k) {
                                continue;
                            }
                            if !seen.contains(k) {
                                seen.insert(k.to_owned());
                            }
                        }
                    } else {
                        cat.for_each_series_pair(id, |nid, _| {
                            let k = cat.name_str(nid);
                            if !seen.contains(k) {
                                seen.insert(k.to_owned());
                            }
                        });
                    }
                }
            }
            return Ok(seen.into_iter().collect());
        }
        let (mut contained, partial_segs, partial_heads) = self.partition_sources(lo, hi)?;
        let matched_bmp = match matched_bmp_pre {
            Some(b) => Some(b),
            None => matched
                .map(|ids| {
                    RoaringBitmap::from_sorted_iter(ids.iter().copied())
                        .map_err(|_| anyhow::anyhow!("matched series must be sorted and unique"))
                })
                .transpose()?,
        };
        if let Some(m) = &matched_bmp
            && !contained.is_empty()
        {
            *contained.to_mut() &= m;
        }
        // Avoid roaring::IntervalStore bit-by-bit `is_disjoint_bitmap` scans when
        // segment `present_ids()` bitmaps contain run-compressed containers.
        if !contained.is_empty() {
            contained.to_mut().remove_run_compression();
        }
        let visible = self.state.series;
        let has_partial = !partial_segs.is_empty() || !partial_heads.is_empty();
        let contained_all_visible = matched_bmp.is_none()
            && contained.len() == visible as u64
            && contained.max() == Some((visible - 1) as u32);
        let head_bound = partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0);
        let mut partial_mask: Option<RoaringBitmap> = if has_partial && ha.is_some() {
            Some(Self::build_partial_mask(
                &partial_segs,
                &partial_heads,
                matched_bmp.as_ref(),
                lo,
                hi,
            )?)
        } else {
            None
        };
        let mut pending: Vec<(String, Vec<SeriesId>)> = Vec::new();
        let mut fast_probes: Vec<(String, SeriesId, bool)> = Vec::new();
        let mut need_mask_names: Vec<String> = Vec::new();
        {
            let cat = self.core.catalog.read();
            for label_name in cat.label_names() {
                check()?;
                let Some(name_bmp) = cat.label_name_postings(label_name) else {
                    continue;
                };
                let is_ha_replica = ha.filter(|h| h.replica_label == label_name);
                if let Some(h) = is_ha_replica {
                    let pmask = partial_mask.as_ref();
                    let mut confirmed = false;
                    let mut cands = Vec::new();
                    for id in name_bmp.iter().take_while(|&id| (id as usize) < visible) {
                        if let Some(m) = &matched_bmp
                            && !m.contains(id)
                        {
                            continue;
                        }
                        if h.source(&cat.key(id)).is_some() {
                            continue;
                        }
                        if contained.contains(id) {
                            confirmed = true;
                            break;
                        }
                        if has_partial && pmask.is_some_and(|pm| pm.contains(id)) {
                            cands.push(id);
                        }
                    }
                    if confirmed {
                        found.push(label_name.to_owned());
                    } else if !cands.is_empty() {
                        pending.push((label_name.to_owned(), cands));
                    }
                    continue;
                }

                // O(1) per-label-name presence RoaringBitmap disjointness check!
                let hit_contained = if contained_all_visible {
                    name_bmp.min().is_some_and(|id| (id as usize) < visible)
                } else {
                    cat.label_name_intersects_bitmap(label_name, &contained, visible)
                };
                if hit_contained {
                    found.push(label_name.to_owned());
                    continue;
                }
                if !has_partial {
                    continue;
                }
                // Check first candidate ID in presence bitmap before building full partial mask.
                if let Some(first) = name_bmp.min()
                    && (first as usize) < visible
                {
                    let first_allowed = matched_bmp.as_ref().is_none_or(|m| m.contains(first));
                    let first_in_partial = first_allowed
                        && ((first as usize) < head_bound
                            || partial_segs
                                .iter()
                                .any(|s| s.has_overlapping_page(first, lo, hi)));
                    if first_in_partial {
                        fast_probes.push((label_name.to_owned(), first, name_bmp.len() > 1));
                    } else if name_bmp.len() > 1 {
                        need_mask_names.push(label_name.to_owned());
                    }
                }
            }
        }
        if !need_mask_names.is_empty() {
            let mask = match &partial_mask {
                Some(m) => m,
                None => partial_mask.insert(Self::build_partial_mask(
                    &partial_segs,
                    &partial_heads,
                    matched_bmp.as_ref(),
                    lo,
                    hi,
                )?),
            };
            let cat = self.core.catalog.read();
            for label_name in need_mask_names {
                check()?;
                if let Some(name_bmp) = cat.label_name_postings(&label_name)
                    && let Some(rep_id) = first_bitmap_intersection(name_bmp, mask, visible)
                {
                    fast_probes.push((label_name, rep_id, name_bmp.len() > 1));
                }
            }
        }
        let missed = self.probe_fast_representatives(
            fast_probes,
            &partial_segs,
            &partial_heads,
            (lo, hi),
            &mut found,
            &check,
        )?;
        if !missed.is_empty() {
            let mask = match &partial_mask {
                Some(m) => m,
                None => partial_mask.insert(Self::build_partial_mask(
                    &partial_segs,
                    &partial_heads,
                    matched_bmp.as_ref(),
                    lo,
                    hi,
                )?),
            };
            let cat = self.core.catalog.read();
            for (label_name, rep_id) in missed {
                check()?;
                if let Some(name_bmp) = cat.label_name_postings(&label_name) {
                    let cands: Vec<SeriesId> = (name_bmp & mask)
                        .iter()
                        .take_while(|&id| (id as usize) < visible)
                        .filter(|&id| id != rep_id)
                        .collect();
                    if !cands.is_empty() {
                        pending.push((label_name, cands));
                    }
                }
            }
        }
        self.probe_pending_candidates(
            pending,
            &partial_segs,
            &partial_heads,
            (lo, hi),
            &mut found,
            &check,
        )?;
        found.sort_unstable();
        found.dedup();
        Ok(found)
    }

    /// Exact distinct label names present in `[lo, hi]` (optionally restricted to `matched`
    /// sorted unique series IDs).
    pub fn label_names(
        &self,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        check: impl Fn() -> Result<()>,
    ) -> Result<BTreeSet<String>> {
        Ok(self
            .label_names_vec_with_bmp(matched, None, lo, hi, check)?
            .into_iter()
            .collect())
    }

    /// Direct SIMD JSON encoding for `/api/v1/labels`.
    pub fn label_names_json(
        &self,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        limit: usize,
        extra_derived: &[Vec<u8>],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<u8>> {
        let mut names = self.label_names_vec_with_bmp(matched, None, lo, hi, check)?;
        for key in extra_derived {
            for (k, _) in model::labels(key) {
                names.push(k.to_owned());
            }
        }
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        Ok(encode_json_str_list(refs, limit, extra_derived.is_empty()))
    }

    /// Blocking-thread `/api/v1/labels` with direct selector-to-posting evaluation
    /// and O(|label_names|) per-label presence bitmap disjointness checks.
    pub fn label_names_matching_json<F>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
        extra_derived: &[Vec<u8>],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<u8>>
    where
        F: Fn(usize, &str) -> bool,
    {
        let lo_ret = self.retained(lo);
        if (hi < lo_ret || self.state.series == 0) && extra_derived.is_empty() {
            return Ok(b"{\"status\":\"success\",\"data\":[]}".to_vec());
        }
        let visible = self.state.series;
        let ha = self.config().cluster_ha.as_ref();
        if ha.is_none() && extra_derived.is_empty() {
            let (contained, partial_segs, partial_heads) = self.partition_sources(lo_ret, hi)?;
            if partial_segs.is_empty() && partial_heads.is_empty() {
                let all_visible = contained.len() == visible as u64
                    && contained.max() == Some((visible - 1) as u32);
                let cat = self.core.catalog.read();
                let matched = self.eval_selectors_in_catalog(&cat, selectors, &check)?;
                if matched.is_empty() {
                    return Ok(b"{\"status\":\"success\",\"data\":[]}".to_vec());
                }
                let refs = Self::contained_label_names_refs(
                    &cat,
                    &matched,
                    &contained,
                    all_visible,
                    visible,
                    limit,
                );
                return Ok(encode_json_str_list(refs, limit, true));
            }
        }
        let matched_bmp = if selectors.is_empty() {
            None
        } else {
            let cat = self.core.catalog.read();
            let set = self.eval_selectors_in_catalog(&cat, selectors, &check)?;
            set.into_bitmap(visible)
        };
        let mut names = if let Some(bmp) = matched_bmp {
            if bmp.is_empty() {
                Vec::new()
            } else {
                self.label_names_vec_with_bmp(None, Some(bmp), lo, hi, check)?
            }
        } else {
            self.label_names_vec_with_bmp(None, None, lo, hi, check)?
        };
        for key in extra_derived {
            for (k, _) in model::labels(key) {
                names.push(k.to_owned());
            }
        }
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        Ok(encode_json_str_list(refs, limit, extra_derived.is_empty()))
    }

    fn contained_label_names_refs<'a>(
        cat: &'a crate::catalog::Catalog,
        matched: &MatchedSet<'a>,
        contained: &RoaringBitmap,
        all_visible: bool,
        visible: usize,
        limit: usize,
    ) -> Vec<&'a str> {
        let effective_limit = if limit == 0 { usize::MAX } else { limit };
        let owned_filter: Option<Postings>;
        let filter: Option<&Postings> = match (all_visible, matched) {
            (true, MatchedSet::All) => None,
            (true, MatchedSet::Posting(p)) => Some(p.as_ref()),
            (false, MatchedSet::All) => {
                let mut bmp = contained.clone();
                bmp.remove_run_compression();
                owned_filter = Some(Postings::Large(Box::new(bmp)));
                owned_filter.as_ref()
            }
            (false, MatchedSet::Posting(p)) => {
                let mut bmp = p.to_bitmap(visible);
                bmp &= contained;
                if bmp.is_empty() {
                    return Vec::new();
                }
                bmp.remove_run_compression();
                owned_filter = Some(Postings::Large(Box::new(bmp)));
                owned_filter.as_ref()
            }
        };
        let mut refs: Vec<&'a str> = Vec::with_capacity(cat.label_name_count());
        for label_name in cat.label_names() {
            let Some(name_bmp) = cat.label_name_postings(label_name) else {
                continue;
            };
            let hit = match filter {
                None => name_bmp.min().is_some_and(|id| (id as usize) < visible),
                Some(f) => name_bitmap_intersects_posting(name_bmp, f, visible),
            };
            if hit {
                refs.push(label_name);
                if refs.len() >= effective_limit {
                    break;
                }
            }
        }
        refs
    }

    /// Strictly non-blocking in-memory fast path for unfiltered `/api/v1/labels`.
    pub fn try_fast_label_names_json(
        &self,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        let empty: &[EmptySelector<'_>] = &[];
        self.try_fast_label_names_matching_json(empty, lo, hi, limit)
    }

    /// Strictly non-blocking in-memory fast path for `/api/v1/labels`, supporting BOTH
    /// unfiltered and `match[]`-filtered requests in O(|label_names|) via presence bitmaps.
    pub fn try_fast_label_names_matching_json<F>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>>
    where
        F: Fn(usize, &str) -> bool,
    {
        if self.config().cluster_ha.is_some() {
            return Ok(None);
        }
        if !selectors.is_empty() && !self.state.rollups.is_empty() {
            return Ok(None);
        }
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(Some(b"{\"status\":\"success\",\"data\":[]}".to_vec()));
        }
        let Some((mut contained, partial_segs, partial_heads)) =
            self.partition_sources_cached(lo, hi)
        else {
            return Ok(None);
        };
        let visible = self.state.series;
        let all_visible =
            contained.len() == visible as u64 && contained.max() == Some((visible - 1) as u32);
        let has_partial = !partial_segs.is_empty() || !partial_heads.is_empty();

        if !has_partial {
            // Avoid running arbitrary regex matchers inline on async worker threads.
            if selectors.iter().any(|(ms, _)| ms.iter().any(|m| m.op >= 2)) {
                return Ok(None);
            }
            let cat = self.core.catalog.read();
            if cat.label_name_count() > 512 {
                return Ok(None);
            }
            let matched = self.eval_selectors_in_catalog(&cat, selectors, &|| Ok(()))?;
            if matched.is_empty() {
                return Ok(Some(b"{\"status\":\"success\",\"data\":[]}".to_vec()));
            }
            let refs = Self::contained_label_names_refs(
                &cat,
                &matched,
                &contained,
                all_visible,
                visible,
                limit,
            );
            return Ok(Some(encode_json_str_list(refs, limit, true)));
        }

        if !selectors.is_empty() {
            return Ok(None);
        }
        if !all_visible && !contained.is_empty() {
            contained.to_mut().remove_run_compression();
        }
        let head_bound = partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0);
        let mut found_owned: Vec<String> = Vec::new();
        let mut fast_probes: Vec<(String, SeriesId)> = Vec::new();
        {
            let cat = self.core.catalog.read();
            if cat.label_name_count() > 256 {
                return Ok(None);
            }
            for label_name in cat.label_names() {
                let Some(name_bmp) = cat.label_name_postings(label_name) else {
                    continue;
                };
                let hit_contained = if all_visible {
                    name_bmp.min().is_some_and(|id| (id as usize) < visible)
                } else {
                    cat.label_name_intersects_bitmap(label_name, &contained, visible)
                };
                if hit_contained {
                    found_owned.push(label_name.to_owned());
                    continue;
                }
                if let Some(first) = name_bmp.min()
                    && (first as usize) < visible
                {
                    let first_in_partial = (first as usize) < head_bound
                        || partial_segs
                            .iter()
                            .any(|s| s.has_overlapping_page(first, lo, hi));
                    if first_in_partial {
                        fast_probes.push((label_name.to_owned(), first));
                    } else if name_bmp.len() > 1 {
                        return Ok(None);
                    }
                }
            }
        }
        if !fast_probes.is_empty() {
            let mut probe_ids: Vec<SeriesId> = fast_probes.iter().map(|(_, id)| *id).collect();
            probe_ids.sort_unstable();
            probe_ids.dedup();
            let Some(hits) =
                self.probe_cached_ids(&probe_ids, &partial_segs, &partial_heads, lo, hi)
            else {
                return Ok(None);
            };
            for (label_name, rep_id) in fast_probes {
                let ok = probe_ids.binary_search(&rep_id).is_ok_and(|pos| hits[pos]);
                if ok {
                    found_owned.push(label_name);
                } else {
                    return Ok(None);
                }
            }
        }
        let refs: Vec<&str> = found_owned.iter().map(String::as_str).collect();
        Ok(Some(encode_json_str_list(refs, limit, false)))
    }

    /// Direct SIMD JSON encoding for `/api/v1/series` that prunes by `[lo, hi]`
    /// and enforces `max_series` + `limit` BEFORE decoding any label strings or
    /// allocating `BTreeMap`s.
    ///
    /// Returns `Ok(None)` only when HA replica stripping or derived rollup keys are
    /// present so caller can handle canonical key deduplication via `format_info_keys`.
    #[allow(clippy::too_many_arguments)]
    pub fn try_series_matching_json<F>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
        max_series: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Option<Vec<u8>>>
    where
        F: Fn(usize, &str) -> bool,
    {
        if self.config().cluster_ha.is_some() || !self.state.rollups.is_empty() {
            return Ok(None);
        }
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(Some(b"{\"status\":\"success\",\"data\":[]}".to_vec()));
        }
        let visible = self.state.series;
        let matched_bmp = {
            let cat = self.core.catalog.read();
            let set = self.eval_selectors_in_catalog(&cat, selectors, &check)?;
            match set.into_bitmap(visible) {
                Some(b) if b.is_empty() => {
                    return Ok(Some(b"{\"status\":\"success\",\"data\":[]}".to_vec()));
                }
                Some(b) => b,
                None => RoaringBitmap::from_sorted_iter(0..visible as u32).unwrap(),
            }
        };
        let (contained, partial_segs, partial_heads) = self.partition_sources(lo, hi)?;
        let mut present_bmp = &matched_bmp & contained.as_ref();
        ensure!(
            (present_bmp.len() as usize) <= max_series,
            "series selection limit exceeded"
        );
        if !partial_segs.is_empty() || !partial_heads.is_empty() {
            let remaining_bmp = &matched_bmp - &present_bmp;
            if !remaining_bmp.is_empty() {
                let mut batch = Vec::with_capacity(1024);
                for id in remaining_bmp.iter() {
                    batch.push(id);
                    if batch.len() == 1024 {
                        check()?;
                        let hits = self.present(&batch, lo, hi)?;
                        for (&cid, ok) in batch.iter().zip(hits) {
                            if ok {
                                present_bmp.insert(cid);
                                ensure!(
                                    (present_bmp.len() as usize) <= max_series,
                                    "series selection limit exceeded"
                                );
                            }
                        }
                        batch.clear();
                    }
                }
                if !batch.is_empty() {
                    check()?;
                    let hits = self.present(&batch, lo, hi)?;
                    for (&cid, ok) in batch.iter().zip(hits) {
                        if ok {
                            present_bmp.insert(cid);
                            ensure!(
                                (present_bmp.len() as usize) <= max_series,
                                "series selection limit exceeded"
                            );
                        }
                    }
                }
            }
        }
        let total = present_bmp.len() as usize;
        if total == 0 {
            return Ok(Some(b"{\"status\":\"success\",\"data\":[]}".to_vec()));
        }
        let take = if limit == 0 { total } else { limit.min(total) };
        let cat = self.core.catalog.read();
        let mut out = Vec::with_capacity(32 + take.min(4096) * 96);
        out.extend_from_slice(b"{\"status\":\"success\",\"data\":[");
        for (idx, id) in present_bmp.iter().take(take).enumerate() {
            if idx % 512 == 0 {
                check()?;
            }
            if idx != 0 {
                out.push(b',');
            }
            out.push(b'{');
            let mut first_label = true;
            cat.for_each_series_pair(id, |nid, vid| {
                if !first_label {
                    out.push(b',');
                }
                first_label = false;
                push_json_str(&mut out, cat.name_str(nid));
                out.push(b':');
                push_json_str(&mut out, cat.value_str(vid));
            });
            out.push(b'}');
        }
        out.extend_from_slice(b"]}");
        Ok(Some(out))
    }
}

#[inline]
fn push_json_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    if crate::kernel::is_json_safe(bytes) {
        out.extend_from_slice(bytes);
        out.push(b'"');
        return;
    }
    for &b in bytes {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\x08' => out.extend_from_slice(b"\\b"),
            b'\x0c' => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0..=0x1f => {
                use std::io::Write;
                let _ = write!(out, "\\u{b:04x}");
            }
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

fn encode_json_str_list(
    mut items: Vec<&str>,
    limit: usize,
    already_sorted_unique: bool,
) -> Vec<u8> {
    if !already_sorted_unique {
        items.sort_unstable();
        items.dedup();
    }
    if limit != 0 && items.len() > limit {
        items.truncate(limit);
    }
    let est = 32 + items.iter().map(|s| s.len() + 3).sum::<usize>();
    let mut out = Vec::with_capacity(est);
    out.extend_from_slice(b"{\"status\":\"success\",\"data\":[");
    for (i, s) in items.iter().enumerate() {
        if i != 0 {
            out.push(b',');
        }
        push_json_str(&mut out, s);
    }
    out.extend_from_slice(b"]}");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        model::{NAME, SampleRef},
        storage::{Batch, Database},
    };

    #[tokio::test]
    async fn high_card_metadata_early_stop_presence_and_series_pruning() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            ..Config::default()
        };
        let db = Database::open(cfg.clone()).unwrap();

        // Write 6,000 series across two metrics with distinct high-cardinality labels.
        let mut batch = Batch::default();
        for i in 0..3_000usize {
            let svc = if i % 20 == 0 { "svc-rare" } else { "svc-main" };
            let tag = format!("val-{:06}", 3_000 - i);
            let k = batch
                .key(&mut [(NAME, "alpha_total"), ("service", svc), ("alpha_id", &tag)])
                .unwrap();
            batch.push(k, SampleRef::float(1_000, i as f64)).unwrap();
        }
        for i in 0..3_000usize {
            let tag = format!("eph-{:06}", i);
            let k = batch
                .key(&mut [(NAME, "beta_total"), ("beta_only", &tag)])
                .unwrap();
            batch.push(k, SampleRef::float(5_000, i as f64)).unwrap();
        }
        db.write_at(batch, 5_000).await.unwrap();
        db.checkpoint().await.unwrap();

        let parse_str_list = |bytes: Vec<u8>| -> Vec<String> {
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(v["status"], "success");
            v["data"]
                .as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_str().unwrap().to_owned())
                .collect()
        };

        // Reopen so ZMPS0002 restores identity_sorted + name_postings.
        drop(db);
        let db = Database::open(cfg).unwrap();
        let snap = db.snapshot();

        // 1. /labels?match[]=alpha_total uses presence bitmaps (must exclude beta_only).
        let m_alpha = [Matcher {
            name: NAME.into(),
            op: 0,
            value: "alpha_total".into(),
        }];
        let sel_alpha = [(m_alpha.as_slice(), |_: usize, _: &str| false)];
        let fast_names = snap
            .try_fast_label_names_matching_json(&sel_alpha, i64::MIN, i64::MAX, 0)
            .unwrap()
            .expect("exact match[] labels should hit in-memory fast path");
        assert_eq!(
            parse_str_list(fast_names),
            vec!["__name__", "alpha_id", "service"]
        );

        // 2. /label/alpha_id/values?match[]=alpha_total&limit=25 early-stops in lex order.
        let fast_vals = snap
            .try_fast_label_values_matching_json("alpha_id", &sel_alpha, i64::MIN, i64::MAX, 25)
            .unwrap()
            .expect("restored identity_sorted label should hit fast early-stop path");
        let got_vals = parse_str_list(fast_vals);
        assert_eq!(got_vals.len(), 25);
        assert_eq!(got_vals[0], "val-000001");
        assert_eq!(got_vals[24], "val-000025");

        // 3. Selective match[] (service="svc-rare", 150 series out of 3,000) with limit=0 and limit=10.
        let m_rare = [
            Matcher {
                name: NAME.into(),
                op: 0,
                value: "alpha_total".into(),
            },
            Matcher {
                name: "service".into(),
                op: 0,
                value: "svc-rare".into(),
            },
        ];
        let sel_rare = [(m_rare.as_slice(), |_: usize, _: &str| false)];
        let rare_all = parse_str_list(
            snap.label_values_matching_json(
                "alpha_id",
                &sel_rare,
                i64::MIN,
                i64::MAX,
                0,
                &[],
                || Ok(()),
            )
            .unwrap(),
        );
        assert_eq!(rare_all.len(), 150);
        assert!(rare_all.windows(2).all(|w| w[0] < w[1]));
        let rare_top10 = parse_str_list(
            snap.try_fast_label_values_matching_json("alpha_id", &sel_rare, i64::MIN, i64::MAX, 10)
                .unwrap()
                .expect("selective match[] should use fast path"),
        );
        assert_eq!(rare_top10, rare_all[..10]);

        // 4. /series time-range pruning + limit + max_series enforcement.
        let series_in_alpha_window = snap
            .try_series_matching_json(&sel_rare, 500, 1_500, 5, 1_000, || Ok(()))
            .unwrap()
            .expect("non-HA non-rollup series should use pruned JSON encoder");
        let parsed: serde_json::Value = serde_json::from_slice(&series_in_alpha_window).unwrap();
        assert_eq!(parsed["data"].as_array().unwrap().len(), 5);
        // Empty outside [500, 1500] for beta_total (points at t=5000).
        let m_beta = [Matcher {
            name: NAME.into(),
            op: 0,
            value: "beta_total".into(),
        }];
        let sel_beta = [(m_beta.as_slice(), |_: usize, _: &str| false)];
        let series_empty = snap
            .try_series_matching_json(&sel_beta, 500, 1_500, 10, 10_000, || Ok(()))
            .unwrap()
            .unwrap();
        let parsed_empty: serde_json::Value = serde_json::from_slice(&series_empty).unwrap();
        assert!(parsed_empty["data"].as_array().unwrap().is_empty());
        // Exceeding max_series must still error even when limit=1.
        assert!(
            snap.try_series_matching_json(&sel_rare, 500, 1_500, 1, 10, || Ok(()))
                .is_err()
        );
    }

    #[tokio::test]
    async fn ha_match_on_replica_label_never_deadlocks_under_concurrent_writer() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: dir.path().to_path_buf(),
            cluster_ha: Some(crate::tenant::Ha {
                cluster_label: "ha_cluster".into(),
                replica_label: "replica".into(),
                ..Default::default()
            }),
            ..Config::default()
        };
        let db = Database::open(cfg).unwrap();
        let mut batch = Batch::default();
        // Grouped HA series (replica stripped) + ungrouped series (replica kept).
        let k_grouped = batch
            .key(&mut [
                (NAME, "up"),
                ("ha_cluster", "c1"),
                ("replica", "r1"),
                ("service", "grouped-svc"),
            ])
            .unwrap();
        let k_plain = batch
            .key(&mut [(NAME, "up"), ("replica", "r1"), ("service", "plain-svc")])
            .unwrap();
        batch.push(k_grouped, SampleRef::float(1_000, 1.0)).unwrap();
        batch.push(k_plain, SampleRef::float(1_000, 1.0)).unwrap();
        db.write_at(batch, 1_000).await.unwrap();

        let snap = db.snapshot();
        let m_rep = [Matcher {
            name: "replica".into(),
            op: 0,
            value: "r1".into(),
        }];
        let sel_rep = [(m_rep.as_slice(), |_: usize, _: &str| false)];

        // Verify both matching_json paths evaluate HA replica selectors without reentrant read locks.
        let vals_json = snap
            .label_values_matching_json("service", &sel_rep, i64::MIN, i64::MAX, 0, &[], || Ok(()))
            .unwrap();
        let vals: serde_json::Value = serde_json::from_slice(&vals_json).unwrap();
        assert_eq!(vals["data"], serde_json::json!(["plain-svc"]));

        let names_json = snap
            .label_names_matching_json(&sel_rep, i64::MIN, i64::MAX, 0, &[], || Ok(()))
            .unwrap();
        let names: serde_json::Value = serde_json::from_slice(&names_json).unwrap();
        assert_eq!(
            names["data"],
            serde_json::json!(["__name__", "replica", "service"])
        );

        // Repeat with concurrent writes contending on `catalog.write()` to prove no write-preferring deadlock.
        let mut handles = Vec::new();
        for t in 0..4usize {
            let s = db.snapshot();
            handles.push(std::thread::spawn(move || {
                let m = [Matcher {
                    name: "replica".into(),
                    op: 0,
                    value: "r1".into(),
                }];
                let sel = [(m.as_slice(), |_: usize, _: &str| false)];
                for _ in 0..25 {
                    let _ = s
                        .label_values_matching_json(
                            "service",
                            &sel,
                            i64::MIN,
                            i64::MAX,
                            0,
                            &[],
                            || Ok(()),
                        )
                        .unwrap();
                    let _ = s
                        .label_names_matching_json(&sel, i64::MIN, i64::MAX, 0, &[], || Ok(()))
                        .unwrap();
                }
                t
            }));
        }
        for i in 0..20usize {
            let mut b = Batch::default();
            let svc = format!("extra-{i}");
            let k = b
                .key(&mut [(NAME, "up"), ("replica", "r1"), ("service", &svc)])
                .unwrap();
            b.push(k, SampleRef::float(2_000 + i as i64, 1.0)).unwrap();
            db.write_at(b, 2_000 + i as i64).await.unwrap();
        }
        for h in handles {
            h.join().unwrap();
        }
    }
}
