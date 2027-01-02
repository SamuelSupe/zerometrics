//! Label-name, label-value, and series-presence metadata queries over a snapshot.
use super::*;
use crate::{
    catalog::{Catalog, Matcher, Postings, ValueId},
    model,
    storage::{
        head::Head,
        segment::{Buffers, Segment},
    },
};
use anyhow::{Result, ensure};
use hashbrown::HashSet;
use parking_lot::RwLock;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::{borrow::Cow, collections::BTreeSet, ops::ControlFlow, sync::Arc};

const EMPTY_JSON: &[u8] = b"{\"status\":\"success\",\"data\":[]}";
type EmptySel<'a> = (&'a [Matcher], fn(usize, &str) -> bool);
type MetaScan = (
    Vec<String>,
    Vec<(String, SeriesId, bool)>,
    Vec<String>,
    Vec<(String, Vec<SeriesId>)>,
);

#[derive(Clone, Copy)]
enum MetaKind<'a> {
    Names,
    Values(&'a str),
}
impl MetaKind<'_> {
    fn ha_applies(self, ha: Option<&crate::tenant::Ha>) -> bool {
        match self {
            Self::Names => ha.is_some(),
            Self::Values(n) => ha.is_some_and(|h| h.replica_label == n),
        }
    }
    fn first_masked(
        self,
        cat: &Catalog,
        key: &str,
        mask: &RoaringBitmap,
        vis: usize,
    ) -> Option<(SeriesId, bool)> {
        let max_id = vis.saturating_sub(1).min(u32::MAX as usize) as u32;
        match self {
            Self::Values(n) => cat
                .label_postings(n, key)
                .and_then(|p| p.first_masked(mask, vis).map(|id| (id, p.len() > 1))),
            Self::Names => cat.label_name_postings(key).and_then(|b| {
                let (s, l) = if b.len() <= mask.len() {
                    (b, mask)
                } else {
                    (mask, b)
                };
                s.iter()
                    .take_while(|&id| id <= max_id)
                    .find(|id| l.contains(*id))
                    .map(|id| (id, b.len() > 1))
            }),
        }
    }
    fn rest_masked(
        self,
        cat: &Catalog,
        key: &str,
        mask: &RoaringBitmap,
        vis: usize,
        skip: SeriesId,
    ) -> Vec<SeriesId> {
        let max_id = vis.saturating_sub(1).min(u32::MAX as usize) as u32;
        let mut out = Vec::new();
        match self {
            Self::Values(n) => {
                if let Some(p) = cat.label_postings(n, key) {
                    p.collect_masked(mask, vis, &mut out);
                    out.retain(|&id| id != skip);
                }
            }
            Self::Names => {
                if let Some(b) = cat.label_name_postings(key) {
                    out.extend(
                        (b & mask)
                            .iter()
                            .take_while(|&id| id <= max_id)
                            .filter(|&id| id != skip),
                    );
                }
            }
        }
        out
    }
}

enum MatchedSet<'a> {
    All,
    Posting(Cow<'a, Postings>),
}
impl<'a> MatchedSet<'a> {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Posting(p) if p.is_empty())
    }
    fn len(&self, vis: usize) -> usize {
        match self {
            Self::All => vis,
            Self::Posting(p) => p.len().min(vis),
        }
    }
    fn into_bitmap(self, vis: usize) -> Option<RoaringBitmap> {
        match self {
            Self::All => None,
            Self::Posting(p) => Some(p.to_bitmap(vis)),
        }
    }
}

struct Sources<'a> {
    lo: i64,
    hi: i64,
    contained: Cow<'a, RoaringBitmap>,
    partial_segs: Vec<&'a Segment>,
    partial_heads: Vec<(Arc<RwLock<Head>>, usize)>,
}
impl<'a> Sources<'a> {
    fn has_partial(&self) -> bool {
        !self.partial_segs.is_empty() || !self.partial_heads.is_empty()
    }
    fn all_visible(&self, vis: usize) -> bool {
        vis > 0
            && self.contained.len() == vis as u64
            && self.contained.max() == Some((vis - 1) as u32)
    }
    fn head_bound(&self) -> usize {
        self.partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0)
    }
    fn first_in_partial(&self, id: SeriesId, hb: usize) -> bool {
        (id as usize) < hb
            || self
                .partial_segs
                .iter()
                .any(|s| s.has_overlapping_page(id, self.lo, self.hi))
    }
    fn build_partial_mask(&self, matched: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let mut mask = RoaringBitmap::new();
        for s in &self.partial_segs {
            mask |= s.overlapping_present_ids(self.lo, self.hi)?;
        }
        for (h, b) in &self.partial_heads {
            h.read().extend_active_bitmap(*b, &mut mask);
        }
        if let Some(m) = matched {
            mask &= m;
        }
        Ok(mask)
    }
    fn probe_ids(
        &self,
        snap: &Snapshot,
        ids: &[SeriesId],
        hits: &mut [bool],
        buf: Option<&mut Buffers>,
        cached_only: bool,
        check: &impl Fn() -> Result<()>,
    ) -> Result<bool> {
        for (h, bound) in &self.partial_heads {
            check()?;
            let g = h.read();
            for (i, &id) in ids.iter().enumerate() {
                if !hits[i] && g.has_point_in(id, *bound, self.lo, self.hi) {
                    hits[i] = true;
                }
            }
        }
        if self.partial_segs.is_empty() || hits.iter().all(|&h| h) {
            return Ok(true);
        }
        if cached_only {
            for s in &self.partial_segs {
                if !snap.core.blocks.try_mark_present_cached(
                    s,
                    ids,
                    self.lo,
                    self.hi,
                    hits,
                    &snap.core.stats,
                ) {
                    return Ok(false);
                }
                if hits.iter().all(|&h| h) {
                    break;
                }
            }
            return Ok(true);
        }
        let mut local;
        let buf = match buf {
            Some(b) => b,
            None => {
                local = Buffers::for_snapshot(snap);
                &mut local
            }
        };
        for s in &self.partial_segs {
            check()?;
            snap.core.blocks.mark_present(
                s,
                ids,
                (self.lo, self.hi),
                hits,
                buf,
                &snap.core.stats,
            )?;
            if hits.iter().all(|&h| h) {
                break;
            }
        }
        Ok(true)
    }
    fn probe_unique(
        &self,
        snap: &Snapshot,
        mut probes: Vec<SeriesId>,
        buf: Option<&mut Buffers>,
        cached_only: bool,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Option<(Vec<SeriesId>, Vec<bool>)>> {
        probes.sort_unstable();
        probes.dedup();
        let mut hits = vec![false; probes.len()];
        if !self.probe_ids(snap, &probes, &mut hits, buf, cached_only, check)? {
            return Ok(None);
        }
        Ok(Some((probes, hits)))
    }
    fn present_batch(
        &self,
        snap: &Snapshot,
        ids: &[SeriesId],
        buf: &mut Buffers,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<bool>> {
        let (mut hits, mut rem_ids, mut rem_pos) = (vec![false; ids.len()], Vec::new(), Vec::new());
        for (i, &id) in ids.iter().enumerate() {
            if self.contained.contains(id) {
                hits[i] = true;
            } else {
                rem_ids.push(id);
                rem_pos.push(i);
            }
        }
        if !rem_ids.is_empty() && self.has_partial() {
            let mut sub = vec![false; rem_ids.len()];
            self.probe_ids(snap, &rem_ids, &mut sub, Some(buf), false, check)?;
            for (&orig, ok) in rem_pos.iter().zip(sub) {
                hits[orig] |= ok;
            }
        }
        Ok(hits)
    }
}

fn value_intersects_posting(
    first: SeriesId,
    many: Option<&Postings>,
    filter: &Postings,
    vis: usize,
) -> bool {
    if vis == 0 || (first as usize) >= vis || filter.is_empty() {
        return false;
    }
    match filter {
        Postings::Large(bmp) => Postings::value_intersects_bitmap(first, many, bmp, vis),
        Postings::One(t) => {
            *t == first || ((*t as usize) < vis && many.is_some_and(|p| p.contains(*t)))
        }
        Postings::Small(ids) => {
            filter.contains(first)
                || many.is_some_and(|p| {
                    ids.iter()
                        .copied()
                        .take_while(|&id| (id as usize) < vis)
                        .any(|id| p.contains(id))
                })
        }
    }
}

fn name_bitmap_intersects_posting(bmp: &RoaringBitmap, filter: &Postings, vis: usize) -> bool {
    if bmp.is_empty() || filter.is_empty() || vis == 0 {
        return false;
    }
    let max_id = (vis - 1).min(u32::MAX as usize) as u32;
    match filter {
        Postings::Large(fb)
            if bmp.max().is_none_or(|m| m <= max_id) || fb.max().is_none_or(|m| m <= max_id) =>
        {
            !bmp.is_disjoint(fb)
        }
        Postings::Large(fb) => bmp
            .iter()
            .take_while(|&id| id <= max_id)
            .any(|id| fb.contains(id)),
        Postings::One(id) => *id <= max_id && bmp.contains(*id),
        Postings::Small(ids) => ids
            .iter()
            .copied()
            .take_while(|&id| id <= max_id)
            .any(|id| bmp.contains(id)),
    }
}

fn collect_values_direct<'a>(
    cat: &'a Catalog,
    name: &str,
    ids: impl Iterator<Item = SeriesId>,
    est_ids: usize,
    limit: usize,
    check: &impl Fn() -> Result<()>,
) -> Result<Vec<&'a str>> {
    let Some(nid) = cat.name_id(name) else {
        return Ok(Vec::new());
    };
    let (vc, mut vids) = (cat.value_count(), Vec::<ValueId>::new());
    let dense = vc > 0 && vc <= 4_000_000 && est_ids.saturating_mul(64) >= vc;
    let mut bits = if dense {
        vec![0u64; vc.div_ceil(64)]
    } else {
        Vec::new()
    };
    let mut seen: HashSet<ValueId, foldhash::fast::RandomState> =
        HashSet::with_hasher(Default::default());
    for (i, id) in ids.enumerate() {
        if i.is_multiple_of(1024) {
            check()?;
        }
        let Some(vid) = cat.series_label_value_id(id, nid) else {
            continue;
        };
        let fresh = if dense && (vid as usize) < vc {
            let (w, m) = (&mut bits[(vid as usize) >> 6], 1u64 << (vid & 63));
            let ok = *w & m == 0;
            *w |= m;
            ok
        } else {
            seen.insert(vid)
        };
        if fresh {
            vids.push(vid);
        }
    }
    let mut refs: Vec<&'a str> = vids.into_iter().map(|v| cat.value_str(v)).collect();
    if limit != 0 && refs.len() > limit {
        refs.select_nth_unstable(limit);
        refs.truncate(limit);
    }
    if refs.len() >= 8_192 {
        refs.par_sort_unstable();
    } else {
        refs.sort_unstable();
    }
    Ok(refs)
}

impl Snapshot {
    #[inline]
    pub fn has_rollups(&self) -> bool {
        !self.state.rollups.is_empty()
    }

    fn partition_sources(
        &self,
        lo: i64,
        hi: i64,
        cached_only: bool,
    ) -> Result<Option<Sources<'_>>> {
        let (mut contained, mut partial_segs, mut partial_heads) =
            (None::<Cow<'_, RoaringBitmap>>, Vec::new(), Vec::new());
        for s in &self.state.segments {
            if s.part.max < lo || s.part.min > hi {
                continue;
            }
            if s.part.min >= lo && s.part.max <= hi {
                let bmp = if cached_only {
                    let Some(b) = s.present_ids_cached() else {
                        return Ok(None);
                    };
                    b
                } else {
                    s.present_ids()?
                };
                match &mut contained {
                    None => contained = Some(Cow::Borrowed(bmp)),
                    Some(c) => *c.to_mut() |= bmp,
                }
            } else {
                partial_segs.push(s.as_ref());
            }
        }
        let mut add_head = |h: &Arc<RwLock<Head>>, bound_opt: Option<usize>| {
            let g = h.read();
            let bound = bound_opt.unwrap_or_else(|| g.len());
            if bound == 0 || g.is_empty() || g.max < lo || g.min > hi {
                return;
            }
            if g.min >= lo && g.max <= hi {
                g.extend_active_bitmap(
                    bound,
                    contained
                        .get_or_insert_with(|| Cow::Owned(RoaringBitmap::new()))
                        .to_mut(),
                );
            } else {
                drop(g);
                partial_heads.push((h.clone(), bound));
            }
        };
        for (_, h) in &self.state.frozen {
            add_head(h, None);
        }
        if self.state.limit > 0 {
            add_head(&self.state.head, Some(self.state.limit));
        }
        Ok(Some(Sources {
            lo,
            hi,
            contained: contained.unwrap_or_else(|| Cow::Owned(RoaringBitmap::new())),
            partial_segs,
            partial_heads,
        }))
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
        let sources = self
            .partition_sources(lo, hi, false)?
            .expect("uncached partition");
        sources.present_batch(self, ids, &mut Buffers::for_snapshot(self), &|| Ok(()))
    }

    fn eval_selectors<'a, F>(
        &self,
        cat: &'a Catalog,
        selectors: &[(&[Matcher], F)],
        check: &impl Fn() -> Result<()>,
    ) -> Result<MatchedSet<'a>>
    where
        F: Fn(usize, &str) -> bool,
    {
        if selectors.is_empty() {
            return Ok(MatchedSet::All);
        }
        let vis = self.state.series;
        if let Some(ha) = self.config().cluster_ha.as_ref()
            && selectors
                .iter()
                .any(|(ms, _)| ms.iter().any(|m| m.name == ha.replica_label))
        {
            let mut ids = Vec::new();
            for (ms, f) in selectors {
                if ms.iter().any(|m| m.name == ha.replica_label) {
                    ids.extend(match_ha_replica(
                        cat,
                        ha,
                        ms,
                        vis,
                        None,
                        &mut |i, v| f(i, v),
                        &mut || check(),
                    )?);
                } else {
                    ids.extend(cat.try_matching(ms, vis, vis, |i, v| f(i, v), check)?);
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
            return Ok(MatchedSet::Posting(cat.try_matching_postings(
                ms,
                vis,
                |i, v| f(i, v),
                check,
            )?));
        }
        let mut sets = Vec::with_capacity(selectors.len());
        for (ms, f) in selectors {
            let p = cat.try_matching_postings(ms, vis, |i, v| f(i, v), check)?;
            if !p.is_empty() {
                sets.push(p);
            }
        }
        Ok(MatchedSet::Posting(if sets.is_empty() {
            Cow::Owned(Postings::Small(Vec::new()))
        } else {
            Postings::union(sets)
        }))
    }

    fn contained_refs<'a>(
        cat: &'a Catalog,
        kind: MetaKind<'_>,
        matched: &MatchedSet<'a>,
        sources: &Sources<'_>,
        vis: usize,
        limit: usize,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<&'a str>> {
        if matched.is_empty() {
            return Ok(Vec::new());
        }
        let (eff_limit, all_vis, mut owned) = (
            if limit == 0 { usize::MAX } else { limit },
            sources.all_visible(vis),
            None,
        );
        let filter = match (all_vis, matched) {
            (true, MatchedSet::All) => None,
            (true, MatchedSet::Posting(p)) => Some(p.as_ref()),
            (false, m) => {
                let mut bmp = match m {
                    MatchedSet::All => sources.contained.as_ref().clone(),
                    MatchedSet::Posting(p) => &p.to_bitmap(vis) & sources.contained.as_ref(),
                };
                if bmp.is_empty() {
                    return Ok(Vec::new());
                }
                bmp.remove_run_compression();
                Some(&*owned.insert(Postings::Large(Box::new(bmp))))
            }
        };
        let MetaKind::Values(name) = kind else {
            let mut refs = Vec::with_capacity(cat.label_name_count());
            for ln in cat.label_names() {
                let Some(bmp) = cat.label_name_postings(ln) else {
                    continue;
                };
                let hit = match filter {
                    None => bmp.min().is_some_and(|id| (id as usize) < vis),
                    Some(f) => name_bitmap_intersects_posting(bmp, f, vis),
                };
                if hit {
                    refs.push(ln);
                    if refs.len() >= eff_limit {
                        break;
                    }
                }
            }
            return Ok(refs);
        };
        let total = cat.label_value_count(name);
        if total == 0 {
            return Ok(Vec::new());
        }
        let Some(filter) = filter else {
            let (mut refs, mut idx) =
                (Vec::with_capacity(eff_limit.min(total).min(65_536)), 0usize);
            let _ = cat.try_for_each_label_value_sorted(name, |val, first, _| {
                if idx.is_multiple_of(1024) {
                    check()?;
                }
                idx += 1;
                if (first as usize) < vis {
                    refs.push(val);
                    if refs.len() >= eff_limit {
                        return Ok(ControlFlow::Break(()));
                    }
                }
                Ok(ControlFlow::Continue(()))
            })?;
            return Ok(refs);
        };
        let m = filter.len();
        let n_label = cat
            .label_name_postings(name)
            .map_or(total as u64, RoaringBitmap::len)
            .max(1);
        let est_scan = if limit == 0 || m < limit {
            total
        } else {
            ((limit as u64).saturating_mul(n_label) / (m as u64).max(1)).min(total as u64) as usize
        };
        if m.saturating_mul(4) < est_scan {
            return collect_values_direct(
                cat,
                name,
                filter.iter().take_while(|&id| (id as usize) < vis),
                m,
                limit,
                check,
            );
        }
        let (mut refs, mut scanned) = (
            Vec::with_capacity(eff_limit.min(total).min(m).min(65_536)),
            0usize,
        );
        let skew_abort = if m <= 65_536 && limit != 0 {
            m.saturating_mul(4).max(4_096)
        } else {
            usize::MAX
        };
        let flow = cat.try_for_each_label_value_sorted(name, |val, first, many| {
            if scanned.is_multiple_of(1024) {
                check()?;
            }
            scanned += 1;
            if scanned > skew_abort {
                return Ok(ControlFlow::Break(true));
            }
            if (first as usize) < vis && value_intersects_posting(first, many, filter, vis) {
                refs.push(val);
                if refs.len() >= eff_limit {
                    return Ok(ControlFlow::Break(false));
                }
            }
            Ok(ControlFlow::Continue(()))
        })?;
        if matches!(flow, ControlFlow::Break(true)) {
            return collect_values_direct(
                cat,
                name,
                filter.iter().take_while(|&id| (id as usize) < vis),
                m,
                limit,
                check,
            );
        }
        Ok(refs)
    }

    #[allow(clippy::too_many_arguments)]
    fn scan_catalog_meta(
        &self,
        sources: &Sources<'_>,
        kind: MetaKind<'_>,
        matched_bmp: Option<&RoaringBitmap>,
        partial_mask: Option<&RoaringBitmap>,
        eff_limit: usize,
        fast_cap: Option<usize>,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Option<MetaScan>> {
        let (vis, ha) = (self.state.series, self.config().cluster_ha.as_ref());
        let ha_rep = match kind {
            MetaKind::Values(n) => ha.filter(|h| h.replica_label == n),
            MetaKind::Names => None,
        };
        let (has_partial, no_ha) = (sources.has_partial(), !kind.ha_applies(ha));
        let (all_vis, hb) = (
            no_ha && matched_bmp.is_none() && sources.all_visible(vis),
            sources.head_bound(),
        );
        let (mut found, mut fast, mut need, mut pend) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let cat = self.core.catalog.read();
        if let Some(cap) = fast_cap {
            let n = match kind {
                MetaKind::Values(n) => cat.label_value_count(n),
                MetaKind::Names => cat.label_name_count(),
            };
            if n > cap {
                return Ok(None);
            }
        }
        let ha_scan = |h: &crate::tenant::Ha,
                       ids: &mut dyn Iterator<Item = SeriesId>,
                       item: &str,
                       found: &mut Vec<String>,
                       pend: &mut Vec<(String, Vec<SeriesId>)>| {
            let (mut ok, mut cands) = (false, Vec::new());
            for id in ids {
                if matched_bmp.is_some_and(|m| !m.contains(id)) || h.source(&cat.key(id)).is_some()
                {
                    continue;
                }
                if sources.contained.contains(id) {
                    ok = true;
                    break;
                }
                if has_partial && partial_mask.is_some_and(|m| m.contains(id)) {
                    cands.push(id);
                }
            }
            if ok {
                found.push(item.to_owned());
            } else if !cands.is_empty() {
                pend.push((item.to_owned(), cands));
            }
        };
        let mut bail = false;
        let mut push_partial = |item: &str, first: SeriesId, more: bool| -> bool {
            if matched_bmp.is_none_or(|m| m.contains(first)) && sources.first_in_partial(first, hb)
            {
                fast.push((item.to_owned(), first, more));
            } else if more {
                if fast_cap.is_some() {
                    bail = true;
                    return false;
                }
                need.push(item.to_owned());
            }
            true
        };
        match kind {
            MetaKind::Values(name) => {
                let mut idx = 0usize;
                let _ = cat.try_for_each_label_value_sorted(name, |val, first, many| {
                    if idx.is_multiple_of(1024) {
                        check()?;
                    }
                    idx += 1;
                    if (first as usize) >= vis {
                        return Ok(ControlFlow::<()>::Continue(()));
                    }
                    if let Some(h) = ha_rep {
                        match many {
                            Some(p) => ha_scan(
                                h,
                                &mut p.iter().take_while(|&id| (id as usize) < vis),
                                val,
                                &mut found,
                                &mut pend,
                            ),
                            None => {
                                ha_scan(h, &mut std::iter::once(first), val, &mut found, &mut pend)
                            }
                        }
                    } else if all_vis
                        || Postings::value_intersects_bitmap(first, many, &sources.contained, vis)
                    {
                        found.push(val.to_owned());
                        if fast_cap.is_none() && found.len() >= eff_limit {
                            return Ok(ControlFlow::Break(()));
                        }
                    } else if has_partial && !push_partial(val, first, many.is_some()) {
                        return Ok(ControlFlow::Break(()));
                    }
                    Ok(ControlFlow::Continue(()))
                })?;
            }
            MetaKind::Names => {
                for ln in cat.label_names() {
                    check()?;
                    let Some(bmp) = cat.label_name_postings(ln) else {
                        continue;
                    };
                    if let Some(h) = ha.filter(|h| h.replica_label == ln) {
                        ha_scan(
                            h,
                            &mut bmp.iter().take_while(|&id| (id as usize) < vis),
                            ln,
                            &mut found,
                            &mut pend,
                        );
                    } else if if all_vis {
                        bmp.min().is_some_and(|id| (id as usize) < vis)
                    } else {
                        cat.label_name_intersects_bitmap(ln, &sources.contained, vis)
                    } {
                        found.push(ln.to_owned());
                    } else if has_partial
                        && let Some(first) = bmp.min()
                        && (first as usize) < vis
                        && !push_partial(ln, first, bmp.len() > 1)
                    {
                        break;
                    }
                }
            }
        }
        Ok((!bail).then_some((found, fast, need, pend)))
    }

    fn ensure_partial_mask<'a>(
        &self,
        slot: &'a mut Option<RoaringBitmap>,
        sources: &Sources<'_>,
        matched: Option<&RoaringBitmap>,
    ) -> Result<&'a RoaringBitmap> {
        if slot.is_none() {
            *slot = Some(sources.build_partial_mask(matched)?);
        }
        Ok(slot.as_ref().unwrap())
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_partial(
        &self,
        sources: &Sources<'_>,
        kind: MetaKind<'_>,
        matched_bmp: Option<&RoaringBitmap>,
        partial_mask: &mut Option<RoaringBitmap>,
        mut fast_probes: Vec<(String, SeriesId, bool)>,
        need_mask: Vec<String>,
        mut pending: Vec<(String, Vec<SeriesId>)>,
        found: &mut Vec<String>,
        check: &impl Fn() -> Result<()>,
    ) -> Result<()> {
        let vis = self.state.series;
        if !need_mask.is_empty() {
            let mask = self.ensure_partial_mask(partial_mask, sources, matched_bmp)?;
            let cat = self.core.catalog.read();
            for key in need_mask {
                check()?;
                if let Some((rep_id, more)) = kind.first_masked(&cat, &key, mask, vis) {
                    fast_probes.push((key, rep_id, more));
                }
            }
        }
        let (mut buf, mut missed) = (Buffers::for_snapshot(self), Vec::new());
        if !fast_probes.is_empty() {
            let ids: Vec<_> = fast_probes.iter().map(|(_, id, _)| *id).collect();
            let (probes, hits) = sources
                .probe_unique(self, ids, Some(&mut buf), false, check)?
                .unwrap();
            for (key, rep_id, more) in fast_probes {
                if probes.binary_search(&rep_id).is_ok_and(|p| hits[p]) {
                    found.push(key);
                } else if more {
                    missed.push((key, rep_id));
                }
            }
        }
        if !missed.is_empty() {
            let mask = self.ensure_partial_mask(partial_mask, sources, matched_bmp)?;
            let cat = self.core.catalog.read();
            for (key, rep_id) in missed {
                check()?;
                let cands = kind.rest_masked(&cat, &key, mask, vis, rep_id);
                if !cands.is_empty() {
                    pending.push((key, cands));
                }
            }
        }
        if !pending.is_empty() && !sources.partial_heads.is_empty() {
            let guards: Vec<_> = sources
                .partial_heads
                .iter()
                .map(|(h, b)| (h.read(), *b))
                .collect();
            pending.retain(|(key, ids)| {
                let hit = ids.iter().any(|&id| {
                    guards
                        .iter()
                        .any(|(g, b)| g.has_point_in(id, *b, sources.lo, sources.hi))
                });
                if hit {
                    found.push(key.clone());
                }
                !hit
            });
        }
        if pending.is_empty() || sources.partial_segs.is_empty() {
            return Ok(());
        }
        let mut seg_union = RoaringBitmap::new();
        for s in &sources.partial_segs {
            seg_union |= s.overlapping_present_ids(sources.lo, sources.hi)?;
        }
        let mut active: Vec<_> = pending
            .into_iter()
            .filter_map(|(k, mut ids)| {
                ids.retain(|id| seg_union.contains(*id));
                (!ids.is_empty()).then_some((k, ids, 0usize))
            })
            .collect();
        let segs_only = Sources {
            lo: sources.lo,
            hi: sources.hi,
            contained: Cow::Borrowed(&seg_union),
            partial_segs: sources.partial_segs.clone(),
            partial_heads: Vec::new(),
        };
        let mut take = 1usize;
        while !active.is_empty() {
            check()?;
            let mut ids = Vec::new();
            for (_, v, off) in &active {
                ids.extend_from_slice(&v[*off..(*off + take).min(v.len())]);
            }
            let (probes, hits) = segs_only
                .probe_unique(self, ids, Some(&mut buf), false, check)?
                .unwrap();
            let mut next = Vec::new();
            for (key, v, off) in active {
                let end = (off + take).min(v.len());
                if v[off..end]
                    .iter()
                    .any(|id| probes.binary_search(id).is_ok_and(|p| hits[p]))
                {
                    found.push(key);
                } else if end < v.len() {
                    next.push((key, v, end));
                }
            }
            active = next;
            take = (take * 4).min(1024);
        }
        Ok(())
    }

    fn resolve_meta_vec(
        &self,
        kind: MetaKind<'_>,
        matched: Option<&[SeriesId]>,
        matched_bmp_pre: Option<RoaringBitmap>,
        (lo, hi): (i64, i64),
        limit: usize,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<String>> {
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(Vec::new());
        }
        let ha = self.config().cluster_ha.as_ref();
        let ha_rep = match kind {
            MetaKind::Values(n) => ha.filter(|h| h.replica_label == n),
            MetaKind::Names => None,
        };
        let mut sources = self
            .partition_sources(lo, hi, false)?
            .expect("uncached partition");
        let small = match kind {
            MetaKind::Values(_) => 4096,
            MetaKind::Names => 256,
        };
        if let Some(ids) = matched
            && (ids.len() <= small || ha_rep.is_some())
        {
            let (mut seen, mut buf) = (BTreeSet::new(), Buffers::for_snapshot(self));
            for batch in ids.chunks(small.min(1024)) {
                check()?;
                let present = sources.present_batch(self, batch, &mut buf, check)?;
                let cat = self.core.catalog.read();
                for (&id, ok) in batch.iter().zip(present) {
                    if !ok {
                        continue;
                    }
                    match kind {
                        MetaKind::Values(n) => {
                            if ha_rep.is_some_and(|h| h.source(&cat.key(id)).is_some()) {
                                continue;
                            }
                            if let Some(vid) = cat
                                .name_id(n)
                                .and_then(|nid| cat.series_label_value_id(id, nid))
                            {
                                let v = cat.value_str(vid);
                                if !v.is_empty() && !seen.contains(v) {
                                    seen.insert(v.to_owned());
                                }
                            }
                        }
                        MetaKind::Names => {
                            let strip = ha.and_then(|h| {
                                h.source(&cat.key(id)).map(|_| h.replica_label.as_str())
                            });
                            cat.for_each_series_pair(id, |nid, _| {
                                let k = cat.name_str(nid);
                                if strip != Some(k) && !seen.contains(k) {
                                    seen.insert(k.to_owned());
                                }
                            });
                        }
                    }
                }
            }
            let mut out: Vec<_> = seen.into_iter().collect();
            if limit != 0 && out.len() > limit {
                out.truncate(limit);
            }
            return Ok(out);
        }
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
            && !sources.contained.is_empty()
        {
            *sources.contained.to_mut() &= m;
        }
        if !sources.contained.is_empty() {
            sources.contained.to_mut().remove_run_compression();
        }
        let (vis, has_partial, no_ha) = (
            self.state.series,
            sources.has_partial(),
            !kind.ha_applies(ha),
        );
        if !has_partial && no_ha {
            let cat = self.core.catalog.read();
            let mset = matched_bmp.map_or(MatchedSet::All, |b| {
                MatchedSet::Posting(Cow::Owned(Postings::Large(Box::new(b))))
            });
            return Ok(
                Self::contained_refs(&cat, kind, &mset, &sources, vis, limit, check)?
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
            );
        }
        let mut partial_mask = (has_partial && !no_ha)
            .then(|| sources.build_partial_mask(matched_bmp.as_ref()))
            .transpose()?;
        if has_partial
            && no_ha
            && limit > 0
            && let MetaKind::Values(name) = kind
        {
            let all_vis = matched_bmp.is_none() && sources.all_visible(vis);
            let hb = sources.head_bound();
            let mut found = Vec::with_capacity(limit.min(4_096));
            let mut resume_after: Option<String> = None;
            let mut batch_cap = limit.saturating_mul(2).clamp(32, 4_096);
            loop {
                let (mut batch_found, mut batch_fast, mut batch_need) =
                    (Vec::new(), Vec::new(), Vec::new());
                let mut last_seen: Option<String> = None;
                let hit_batch_cap = {
                    let cat = self.core.catalog.read();
                    let mut idx = 0usize;
                    let flow = cat.try_for_each_label_value_sorted_from(
                        name,
                        resume_after.as_deref().map(str::as_bytes),
                        |val, first, many| {
                            if idx.is_multiple_of(1024) {
                                check()?;
                            }
                            idx += 1;
                            if (first as usize) >= vis {
                                return Ok(ControlFlow::Continue(()));
                            }
                            if all_vis
                                || Postings::value_intersects_bitmap(
                                    first,
                                    many,
                                    &sources.contained,
                                    vis,
                                )
                            {
                                batch_found.push(val.to_owned());
                                if found.len() + batch_found.len() >= limit
                                    && batch_fast.is_empty()
                                    && batch_need.is_empty()
                                {
                                    return Ok(ControlFlow::Break(false));
                                }
                            } else if matched_bmp.as_ref().is_none_or(|m| m.contains(first))
                                && sources.first_in_partial(first, hb)
                            {
                                batch_fast.push((val.to_owned(), first, many.is_some()));
                            } else if many.is_some() {
                                batch_need.push(val.to_owned());
                            }
                            if batch_found.len() + batch_fast.len() + batch_need.len() >= batch_cap
                            {
                                last_seen = Some(val.to_owned());
                                return Ok(ControlFlow::Break(true));
                            }
                            Ok(ControlFlow::Continue(()))
                        },
                    )?;
                    matches!(flow, ControlFlow::Break(true))
                };
                found.extend(batch_found);
                if !batch_fast.is_empty() || !batch_need.is_empty() {
                    self.resolve_partial(
                        &sources,
                        kind,
                        matched_bmp.as_ref(),
                        &mut partial_mask,
                        batch_fast,
                        batch_need,
                        Vec::new(),
                        &mut found,
                        check,
                    )?;
                }
                if found.len() >= limit || !hit_batch_cap {
                    break;
                }
                resume_after = last_seen;
                batch_cap = batch_cap.saturating_mul(2).min(4_096);
            }
            found.sort_unstable();
            found.dedup();
            if found.len() > limit {
                found.truncate(limit);
            }
            return Ok(found);
        }
        let eff_limit = if limit == 0 { usize::MAX } else { limit };
        let (mut found, fast, need, pend) = self
            .scan_catalog_meta(
                &sources,
                kind,
                matched_bmp.as_ref(),
                partial_mask.as_ref(),
                eff_limit,
                None,
                check,
            )?
            .unwrap();
        self.resolve_partial(
            &sources,
            kind,
            matched_bmp.as_ref(),
            &mut partial_mask,
            fast,
            need,
            pend,
            &mut found,
            check,
        )?;
        found.sort_unstable();
        found.dedup();
        if limit != 0 && found.len() > limit {
            found.truncate(limit);
        }
        Ok(found)
    }

    pub fn label_values(
        &self,
        name: &str,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        check: impl Fn() -> Result<()>,
    ) -> Result<BTreeSet<String>> {
        Ok(self
            .resolve_meta_vec(MetaKind::Values(name), matched, None, (lo, hi), 0, &check)?
            .into_iter()
            .collect())
    }
    pub fn label_names(
        &self,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        check: impl Fn() -> Result<()>,
    ) -> Result<BTreeSet<String>> {
        Ok(self
            .resolve_meta_vec(MetaKind::Names, matched, None, (lo, hi), 0, &check)?
            .into_iter()
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn meta_json<F: Fn(usize, &str) -> bool>(
        &self,
        kind: MetaKind<'_>,
        matched: Option<&[SeriesId]>,
        selectors: Option<&[(&[Matcher], F)]>,
        (lo, hi): (i64, i64),
        limit: usize,
        extra_derived: &[Vec<u8>],
        fast_only: bool,
        check: impl Fn() -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        if hi < lo {
            return Ok(Some(EMPTY_JSON.to_vec()));
        }
        if fast_only && (self.config().cluster_ha.is_some() || !self.state.rollups.is_empty()) {
            return Ok(None);
        }
        let lo_ret = self.retained(lo);
        let sels = selectors.unwrap_or(&[]);
        let unfiltered = matched.is_none() && sels.is_empty();
        let has_derived = matches!(kind, MetaKind::Values(n) if n == model::NAME)
            && unfiltered
            && !self.state.rollups.is_empty();
        if (hi < lo_ret || self.state.series == 0) && extra_derived.is_empty() && !has_derived {
            return Ok(Some(EMPTY_JSON.to_vec()));
        }
        let (no_ha, vis) = (
            !kind.ha_applies(self.config().cluster_ha.as_ref()),
            self.state.series,
        );
        if (fast_only || (no_ha && extra_derived.is_empty() && !has_derived))
            && let Some(mut sources) = self.partition_sources(lo_ret, hi, fast_only)?
        {
            if !sources.has_partial() {
                if fast_only && sels.iter().any(|(ms, _)| ms.iter().any(|m| m.op >= 2)) {
                    return Ok(None);
                }
                let cat = self.core.catalog.read();
                let ok_inline = !fast_only
                    || match kind {
                        MetaKind::Names => {
                            if cat.label_name_count() > 512 {
                                return Ok(None);
                            }
                            true
                        }
                        MetaKind::Values(n) => {
                            cat.label_value_count(n) <= 2_048
                                || (limit != 0 && limit <= 4_096 && cat.is_label_sorted_ready(n))
                        }
                    };
                if fast_only && !ok_inline && sels.is_empty() {
                    return Ok(None);
                }
                let mset = match (matched, selectors) {
                    (Some(ids), _) => {
                        MatchedSet::Posting(Cow::Owned(Postings::from_sorted_ids(ids.to_vec())))
                    }
                    (None, Some(s)) => self.eval_selectors(&cat, s, &check)?,
                    (None, None) => MatchedSet::All,
                };
                if fast_only && !ok_inline && mset.len(vis) > 2_048 {
                    return Ok(None);
                }
                let refs = Self::contained_refs(&cat, kind, &mset, &sources, vis, limit, &check)?;
                return Ok(Some(encode_json_str_list(refs, limit, true)));
            }
            if fast_only {
                if !sels.is_empty() {
                    return Ok(None);
                }
                if !sources.all_visible(vis) && !sources.contained.is_empty() {
                    sources.contained.to_mut().remove_run_compression();
                }
                let cap = match kind {
                    MetaKind::Values(_) => 2048,
                    MetaKind::Names => 256,
                };
                let Some((mut found, fast, _, _)) = self.scan_catalog_meta(
                    &sources,
                    kind,
                    None,
                    None,
                    usize::MAX,
                    Some(cap),
                    &|| Ok(()),
                )?
                else {
                    return Ok(None);
                };
                if !fast.is_empty() {
                    let ids: Vec<_> = fast.iter().map(|(_, id, _)| *id).collect();
                    let Some((probes, hits)) =
                        sources.probe_unique(self, ids, None, true, &|| Ok(()))?
                    else {
                        return Ok(None);
                    };
                    for (item, rep_id, more) in fast {
                        if probes.binary_search(&rep_id).is_ok_and(|p| hits[p]) {
                            found.push(item);
                        } else if more {
                            return Ok(None);
                        }
                    }
                }
                let refs: Vec<&str> = found.iter().map(String::as_str).collect();
                return Ok(Some(encode_json_str_list(refs, limit, false)));
            }
        } else if fast_only {
            return Ok(None);
        }
        let early =
            if !has_derived && extra_derived.is_empty() && matches!(kind, MetaKind::Values(_)) {
                limit
            } else {
                0
            };
        let mut items = if !sels.is_empty() {
            let bmp = {
                let cat = self.core.catalog.read();
                self.eval_selectors(&cat, sels, &check)?.into_bitmap(vis)
            };
            match bmp {
                Some(b) if b.is_empty() => Vec::new(),
                Some(b) if matches!(kind, MetaKind::Values(_)) && (b.len() <= 4096 || !no_ha) => {
                    let ids: Vec<SeriesId> = b.iter().collect();
                    self.resolve_meta_vec(kind, Some(&ids), None, (lo, hi), early, &check)?
                }
                b => self.resolve_meta_vec(kind, None, b, (lo, hi), early, &check)?,
            }
        } else {
            self.resolve_meta_vec(kind, matched, None, (lo, hi), early, &check)?
        };
        if has_derived {
            items.extend(self.derived_names());
        }
        for key in extra_derived {
            match kind {
                MetaKind::Values(n) => {
                    let v = model::label(key, n);
                    if !v.is_empty() {
                        items.push(v.to_owned());
                    }
                }
                MetaKind::Names => items.extend(model::labels(key).map(|(k, _)| k.to_owned())),
            }
        }
        let refs: Vec<&str> = items.iter().map(String::as_str).collect();
        Ok(Some(encode_json_str_list(
            refs,
            limit,
            !has_derived && extra_derived.is_empty(),
        )))
    }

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
        Ok(self
            .meta_json::<fn(usize, &str) -> bool>(
                MetaKind::Values(name),
                matched,
                None,
                (lo, hi),
                limit,
                extra_derived,
                false,
                check,
            )?
            .unwrap())
    }
    #[allow(clippy::too_many_arguments)]
    pub fn label_values_matching_json<F: Fn(usize, &str) -> bool>(
        &self,
        name: &str,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
        extra_derived: &[Vec<u8>],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<u8>> {
        Ok(self
            .meta_json(
                MetaKind::Values(name),
                None,
                Some(selectors),
                (lo, hi),
                limit,
                extra_derived,
                false,
                check,
            )?
            .unwrap())
    }
    pub fn label_names_matching_json<F: Fn(usize, &str) -> bool>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
        extra_derived: &[Vec<u8>],
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<u8>> {
        Ok(self
            .meta_json(
                MetaKind::Names,
                None,
                Some(selectors),
                (lo, hi),
                limit,
                extra_derived,
                false,
                check,
            )?
            .unwrap())
    }
    pub fn try_fast_label_values_json(
        &self,
        name: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        self.meta_json(
            MetaKind::Values(name),
            None,
            Some(&[] as &[EmptySel<'_>]),
            (lo, hi),
            limit,
            &[],
            true,
            || Ok(()),
        )
    }
    pub fn try_fast_label_values_matching_json<F: Fn(usize, &str) -> bool>(
        &self,
        name: &str,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        self.meta_json(
            MetaKind::Values(name),
            None,
            Some(selectors),
            (lo, hi),
            limit,
            &[],
            true,
            || Ok(()),
        )
    }
    pub fn try_fast_label_names_json(
        &self,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        self.meta_json(
            MetaKind::Names,
            None,
            Some(&[] as &[EmptySel<'_>]),
            (lo, hi),
            limit,
            &[],
            true,
            || Ok(()),
        )
    }
    pub fn try_fast_label_names_matching_json<F: Fn(usize, &str) -> bool>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        self.meta_json(
            MetaKind::Names,
            None,
            Some(selectors),
            (lo, hi),
            limit,
            &[],
            true,
            || Ok(()),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn try_series_matching_json<F: Fn(usize, &str) -> bool>(
        &self,
        selectors: &[(&[Matcher], F)],
        lo: i64,
        hi: i64,
        limit: usize,
        max_series: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Option<Vec<u8>>> {
        if self.config().cluster_ha.is_some() || !self.state.rollups.is_empty() {
            return Ok(None);
        }
        let lo = self.retained(lo);
        if hi < lo || self.state.series == 0 {
            return Ok(Some(EMPTY_JSON.to_vec()));
        }
        let vis = self.state.series;
        let matched = {
            let cat = self.core.catalog.read();
            match self
                .eval_selectors(&cat, selectors, &check)?
                .into_bitmap(vis)
            {
                Some(b) if b.is_empty() => return Ok(Some(EMPTY_JSON.to_vec())),
                Some(b) => b,
                None => RoaringBitmap::from_sorted_iter(0..vis as u32).unwrap(),
            }
        };
        let sources = self
            .partition_sources(lo, hi, false)?
            .expect("uncached partition");
        let mut present = &matched & sources.contained.as_ref();
        ensure!(
            (present.len() as usize) <= max_series,
            crate::model::SelectionLimit::Series(max_series)
        );
        if sources.has_partial() {
            let mut rem = &matched - &present;
            if rem.len() > 8_192 {
                rem &= sources.build_partial_mask(None)?;
            }
            if !rem.is_empty() {
                let (mut buf, rem_ids): (_, Vec<_>) =
                    (Buffers::for_snapshot(self), rem.iter().collect());
                let mut hits = Vec::with_capacity(1024);
                for batch in rem_ids.chunks(1024) {
                    check()?;
                    hits.clear();
                    hits.resize(batch.len(), false);
                    sources.probe_ids(self, batch, &mut hits, Some(&mut buf), false, &check)?;
                    for (&cid, &ok) in batch.iter().zip(&hits) {
                        if ok {
                            present.insert(cid);
                            ensure!(
                                (present.len() as usize) <= max_series,
                                crate::model::SelectionLimit::Series(max_series)
                            );
                        }
                    }
                }
            }
        }
        let total = present.len() as usize;
        if total == 0 {
            return Ok(Some(EMPTY_JSON.to_vec()));
        }
        let take = if limit == 0 { total } else { limit.min(total) };
        let cat = self.core.catalog.read();
        let mut out = Vec::with_capacity(32 + take.min(4096) * 96);
        out.extend_from_slice(b"{\"status\":\"success\",\"data\":[");
        for (idx, id) in present.iter().take(take).enumerate() {
            if idx.is_multiple_of(512) {
                check()?;
            }
            if idx != 0 {
                out.push(b',');
            }
            out.push(b'{');
            let mut first = true;
            cat.for_each_series_pair(id, |nid, vid| {
                if !first {
                    out.push(b',');
                }
                first = false;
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
    let bytes = s.as_bytes();
    if crate::kernel::is_json_safe(bytes) {
        out.push(b'"');
        out.extend_from_slice(bytes);
        out.push(b'"');
    } else {
        let _ = serde_json::to_writer(&mut *out, s);
    }
}

fn encode_json_str_list(mut items: Vec<&str>, limit: usize, sorted_unique: bool) -> Vec<u8> {
    if !sorted_unique {
        if items.len() >= 8_192 {
            items.par_sort_unstable();
        } else {
            items.sort_unstable();
        }
        items.dedup();
    }
    if limit != 0 && items.len() > limit {
        items.truncate(limit);
    }
    let mut out = Vec::with_capacity(32 + items.iter().map(|s| s.len() + 3).sum::<usize>());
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
        drop(db);
        let db = Database::open(cfg).unwrap();
        let snap = db.snapshot();
        let m_alpha = [Matcher {
            name: NAME.into(),
            op: 0,
            value: "alpha_total".into(),
        }];
        let sel_alpha = [(m_alpha.as_slice(), |_: usize, _: &str| false)];
        let fast_names = snap
            .try_fast_label_names_matching_json(&sel_alpha, i64::MIN, i64::MAX, 0)
            .unwrap()
            .expect("fast names");
        assert_eq!(
            parse_str_list(fast_names),
            vec!["__name__", "alpha_id", "service"]
        );
        let fast_vals = snap
            .try_fast_label_values_matching_json("alpha_id", &sel_alpha, i64::MIN, i64::MAX, 25)
            .unwrap()
            .expect("fast vals");
        let got_vals = parse_str_list(fast_vals);
        assert_eq!(got_vals.len(), 25);
        assert_eq!(got_vals[0], "val-000001");
        assert_eq!(got_vals[24], "val-000025");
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
                .expect("fast rare"),
        );
        assert_eq!(rare_top10, rare_all[..10]);
        let series_in_alpha_window = snap
            .try_series_matching_json(&sel_rare, 500, 1_500, 5, 1_000, || Ok(()))
            .unwrap()
            .expect("pruned series");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&series_in_alpha_window).unwrap()["data"]
                .as_array()
                .unwrap()
                .len(),
            5
        );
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
        assert!(
            serde_json::from_slice::<serde_json::Value>(&series_empty).unwrap()["data"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let err = snap
            .try_series_matching_json(&sel_rare, 500, 1_500, 1, 10, || Ok(()))
            .unwrap_err();
        assert!(matches!(
            err.downcast_ref::<crate::model::SelectionLimit>(),
            Some(crate::model::SelectionLimit::Series(10))
        ));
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
        let vals: serde_json::Value = serde_json::from_slice(
            &snap
                .label_values_matching_json("service", &sel_rep, i64::MIN, i64::MAX, 0, &[], || {
                    Ok(())
                })
                .unwrap(),
        )
        .unwrap();
        assert_eq!(vals["data"], serde_json::json!(["plain-svc"]));
        let names: serde_json::Value = serde_json::from_slice(
            &snap
                .label_names_matching_json(&sel_rep, i64::MIN, i64::MAX, 0, &[], || Ok(()))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            names["data"],
            serde_json::json!(["__name__", "replica", "service"])
        );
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
