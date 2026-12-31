//! Label-name, label-value, and series-presence metadata queries over a snapshot.
use super::*;
use crate::{
    catalog::Postings,
    model,
    storage::{
        head::Head,
        segment::{Buffers, Segment},
    },
};
use anyhow::{Result, ensure};
use parking_lot::RwLock;
use roaring::RoaringBitmap;
use std::{borrow::Cow, collections::BTreeSet, ops::ControlFlow, sync::Arc};

type Partitioned<'a> = (
    Cow<'a, RoaringBitmap>,
    Vec<&'a Segment>,
    Vec<(Arc<RwLock<Head>>, usize)>,
);

impl Snapshot {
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

    /// Fast-probe one representative series ID per candidate label/value in a single batch
    /// before materializing potentially huge posting lists. Returns only the candidates whose
    /// representative ID did not have a point in `[lo, hi]` and still have additional postings.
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

    fn label_values_vec(
        &self,
        name: &str,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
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
        // without copying full raw keys or building intermediate bitmaps.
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
                for (&id, ok) in batch.iter().zip(present) {
                    if !ok {
                        continue;
                    }
                    if let Some(ha) = ha_replica
                        && ha.source(&cat.key(id)).is_some()
                    {
                        continue;
                    }
                    let v = cat.label(id, name);
                    if !v.is_empty() && !seen.contains(v) {
                        seen.insert(v.to_owned());
                    }
                }
            }
            return Ok(seen.into_iter().collect());
        }
        let (mut contained, partial_segs, partial_heads) = self.partition_sources(lo, hi)?;
        let matched_bmp = matched
            .map(|ids| {
                let mut b = RoaringBitmap::from_sorted_iter(ids.iter().copied())
                    .map_err(|_| anyhow::anyhow!("matched series must be sorted and unique"))?;
                b.optimize();
                Ok::<_, anyhow::Error>(b)
            })
            .transpose()?;
        if let Some(m) = &matched_bmp
            && !contained.is_empty()
        {
            *contained.to_mut() &= m;
        }
        let visible = self.state.series;
        let has_partial = !partial_segs.is_empty() || !partial_heads.is_empty();
        let contained_all_visible = ha_replica.is_none()
            && matched_bmp.is_none()
            && contained.len() == visible as u64
            && contained.max() == Some((visible - 1) as u32);
        let head_bound = partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0);
        // Lazy partial_mask: only built if an HA scan needs it, a candidate's `first` ID
        // doesn't overlap partial sources, or a representative probe misses.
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
        {
            let cat = self.core.catalog.read();
            let mut idx = 0usize;
            let _ = cat.try_for_each_label_value(name, |val, first, many| {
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
        Ok(found)
    }

    /// Exact distinct values for `name` present in `[lo, hi]` (optionally restricted to `matched`
    /// sorted unique series IDs). Uses inverted postings + segment-contained bitmaps + existence
    /// short-circuiting to avoid scanning millions of series or cloning raw keys.
    pub fn label_values(
        &self,
        name: &str,
        matched: Option<&[SeriesId]>,
        lo: i64,
        hi: i64,
        check: impl Fn() -> Result<()>,
    ) -> Result<BTreeSet<String>> {
        Ok(self
            .label_values_vec(name, matched, lo, hi, check)?
            .into_iter()
            .collect())
    }

    /// Direct SIMD JSON encoding for `/api/v1/label/<name>/values` without intermediate
    /// `BTreeSet` or `serde_json::Value` allocations. On contained wide windows, borrows `&str`
    /// straight from the catalog with zero per-value `String` allocations.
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
        // Zero-String-allocation fast path for wide contained windows (handles 10K+ cardinality).
        if matched.is_none()
            && ha_replica.is_none()
            && extra_derived.is_empty()
            && !has_derived_names
        {
            let (contained, partial_segs, partial_heads) = self.partition_sources(lo_ret, hi)?;
            if partial_segs.is_empty() && partial_heads.is_empty() {
                let visible = self.state.series;
                let all_visible = contained.len() == visible as u64
                    && contained.max() == Some((visible - 1) as u32);
                let cat = self.core.catalog.read();
                let mut refs: Vec<&str> = Vec::with_capacity(cat.label_value_count(name));
                let mut idx = 0usize;
                let _ = cat.try_for_each_label_value(name, |val, first, many| {
                    if idx.is_multiple_of(1024) {
                        check()?;
                    }
                    idx += 1;
                    if (first as usize) < visible
                        && (all_visible
                            || Postings::value_intersects_bitmap(first, many, &contained, visible))
                    {
                        refs.push(val);
                    }
                    Ok(ControlFlow::<()>::Continue(()))
                })?;
                return Ok(encode_json_str_list(refs, limit, false));
            }
        }
        let mut values = self.label_values_vec(name, matched, lo, hi, check)?;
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
    /// Returns `Ok(None)` if any disk I/O, high-cardinality scan (>2048 values), HA stripping,
    /// or missed representative fallback is needed (caller should fall back to `spawn_blocking`).
    pub fn try_fast_label_values_json(
        &self,
        name: &str,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        if self
            .config()
            .cluster_ha
            .as_ref()
            .is_some_and(|ha| ha.replica_label == name)
        {
            return Ok(None);
        }
        if name == model::NAME && !self.state.rollups.is_empty() {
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
            if !has_partial {
                let mut refs: Vec<&str> = Vec::with_capacity(count);
                let _ = cat.try_for_each_label_value(name, |val, first, many| {
                    if (first as usize) < visible
                        && (all_visible
                            || Postings::value_intersects_bitmap(first, many, &contained, visible))
                    {
                        refs.push(val);
                    }
                    Ok(ControlFlow::<()>::Continue(()))
                })?;
                return Ok(Some(encode_json_str_list(refs, limit, false)));
            }
            let mut need_fallback = false;
            let _ = cat.try_for_each_label_value(name, |val, first, many| {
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

    fn label_names_vec(
        &self,
        matched: Option<&[SeriesId]>,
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
            && ids.len() <= 4096
        {
            if ids.is_empty() {
                return Ok(found);
            }
            let mut seen = BTreeSet::new();
            for batch in ids.chunks(1024) {
                check()?;
                let present = self.present(batch, lo, hi)?;
                let cat = self.core.catalog.read();
                for (&id, ok) in batch.iter().zip(present) {
                    if !ok {
                        continue;
                    }
                    let key = cat.key(id);
                    let strip = ha.and_then(|h| h.source(&key).map(|_| h.replica_label.as_str()));
                    for (k, _) in model::labels(&key) {
                        if strip == Some(k) {
                            continue;
                        }
                        if !seen.contains(k) {
                            seen.insert(k.to_owned());
                        }
                    }
                }
            }
            return Ok(seen.into_iter().collect());
        }
        let (mut contained, partial_segs, partial_heads) = self.partition_sources(lo, hi)?;
        let matched_bmp = matched
            .map(|ids| {
                let mut b = RoaringBitmap::from_sorted_iter(ids.iter().copied())
                    .map_err(|_| anyhow::anyhow!("matched series must be sorted and unique"))?;
                b.optimize();
                Ok::<_, anyhow::Error>(b)
            })
            .transpose()?;
        if let Some(m) = &matched_bmp
            && !contained.is_empty()
        {
            *contained.to_mut() &= m;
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
                let is_ha_replica = ha.filter(|h| h.replica_label == label_name);
                let mut confirmed = false;
                let mut cands = Vec::new();
                let mut first_rep = None;
                let mut saw_other_partial = false;
                let _ = cat.try_for_each_label_posting(label_name, |first, many| {
                    if (first as usize) >= visible {
                        return Ok(ControlFlow::Continue(()));
                    }
                    if let Some(h) = is_ha_replica {
                        let pmask = partial_mask.as_ref();
                        let mut visit_id = |id: SeriesId| -> bool {
                            if let Some(m) = &matched_bmp
                                && !m.contains(id)
                            {
                                return false;
                            }
                            if h.source(&cat.key(id)).is_some() {
                                return false;
                            }
                            if contained.contains(id) {
                                confirmed = true;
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
                                    return Ok(ControlFlow::Break(()));
                                }
                            }
                        } else if visit_id(first) {
                            return Ok(ControlFlow::Break(()));
                        }
                        return Ok(ControlFlow::Continue(()));
                    }
                    if contained_all_visible
                        || Postings::value_intersects_bitmap(first, many, &contained, visible)
                    {
                        confirmed = true;
                        return Ok(ControlFlow::Break(()));
                    }
                    if has_partial && first_rep.is_none() {
                        let first_allowed = matched_bmp.as_ref().is_none_or(|m| m.contains(first));
                        let first_in_partial = first_allowed
                            && ((first as usize) < head_bound
                                || partial_segs
                                    .iter()
                                    .any(|s| s.has_overlapping_page(first, lo, hi)));
                        if first_in_partial {
                            first_rep = Some(first);
                            if contained.is_empty() {
                                return Ok(ControlFlow::Break(()));
                            }
                        } else if many.is_some() {
                            saw_other_partial = true;
                        }
                    }
                    Ok(ControlFlow::Continue(()))
                })?;
                if confirmed {
                    found.push(label_name.to_owned());
                } else if let Some(rep_id) = first_rep {
                    fast_probes.push((label_name.to_owned(), rep_id, true));
                } else if !cands.is_empty() {
                    cands.sort_unstable();
                    cands.dedup();
                    pending.push((label_name.to_owned(), cands));
                } else if saw_other_partial {
                    need_mask_names.push(label_name.to_owned());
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
                let mut rep = None;
                let _ = cat.try_for_each_label_posting(&label_name, |first, many| {
                    if (first as usize) >= visible {
                        return Ok(ControlFlow::Continue(()));
                    }
                    if mask.contains(first) {
                        rep = Some(first);
                        return Ok(ControlFlow::Break(()));
                    }
                    if let Some(p) = many
                        && let Some(id) = p.first_masked(mask, visible)
                    {
                        rep = Some(id);
                        return Ok(ControlFlow::Break(()));
                    }
                    Ok(ControlFlow::Continue(()))
                })?;
                if let Some(rep_id) = rep {
                    fast_probes.push((label_name, rep_id, true));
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
                let mut cands = Vec::new();
                let _ = cat.try_for_each_label_posting(&label_name, |first, many| {
                    if (first as usize) >= visible {
                        return Ok(ControlFlow::Continue(()));
                    }
                    if let Some(postings) = many {
                        if postings.intersects_bitmap(mask, visible) {
                            postings.collect_masked(mask, visible, &mut cands);
                        }
                    } else if mask.contains(first) {
                        cands.push(first);
                    }
                    Ok(ControlFlow::<()>::Continue(()))
                })?;
                cands.retain(|&id| id != rep_id);
                if !cands.is_empty() {
                    cands.sort_unstable();
                    cands.dedup();
                    pending.push((label_name, cands));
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
            .label_names_vec(matched, lo, hi, check)?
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
        let mut names = self.label_names_vec(matched, lo, hi, check)?;
        for key in extra_derived {
            for (k, _) in model::labels(key) {
                names.push(k.to_owned());
            }
        }
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        Ok(encode_json_str_list(refs, limit, extra_derived.is_empty()))
    }

    /// Strictly non-blocking in-memory fast path for unfiltered `/api/v1/labels`.
    pub fn try_fast_label_names_json(
        &self,
        lo: i64,
        hi: i64,
        limit: usize,
    ) -> Result<Option<Vec<u8>>> {
        if self.config().cluster_ha.is_some() {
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
        let head_bound = partial_heads
            .iter()
            .map(|(h, _)| h.read().series_bound())
            .max()
            .unwrap_or(0);
        let mut found_owned: Vec<String> = Vec::new();
        let mut fast_probes: Vec<(String, SeriesId)> = Vec::new();
        {
            let cat = self.core.catalog.read();
            let count = cat.label_name_count();
            if count > 256 {
                return Ok(None);
            }
            if !has_partial {
                let mut refs: Vec<&str> = Vec::with_capacity(count);
                for label_name in cat.label_names() {
                    let hit = cat
                        .try_for_each_label_posting(label_name, |first, many| {
                            if (first as usize) < visible
                                && (all_visible
                                    || Postings::value_intersects_bitmap(
                                        first, many, &contained, visible,
                                    ))
                            {
                                Ok(ControlFlow::Break(()))
                            } else {
                                Ok(ControlFlow::Continue(()))
                            }
                        })?
                        .is_break();
                    if hit {
                        refs.push(label_name);
                    }
                }
                // `Catalog::postings` is a BTreeMap, so `cat.label_names()` is already sorted & unique.
                return Ok(Some(encode_json_str_list(refs, limit, true)));
            }
            for label_name in cat.label_names() {
                let mut confirmed = false;
                let mut first_rep = None;
                let mut saw_other_partial = false;
                let _ = cat.try_for_each_label_posting(label_name, |first, many| {
                    if (first as usize) >= visible {
                        return Ok(ControlFlow::Continue(()));
                    }
                    if all_visible
                        || Postings::value_intersects_bitmap(first, many, &contained, visible)
                    {
                        confirmed = true;
                        return Ok(ControlFlow::Break(()));
                    }
                    if first_rep.is_none() {
                        let first_in_partial = (first as usize) < head_bound
                            || partial_segs
                                .iter()
                                .any(|s| s.has_overlapping_page(first, lo, hi));
                        if first_in_partial {
                            first_rep = Some(first);
                            if contained.is_empty() {
                                return Ok(ControlFlow::Break(()));
                            }
                        } else if many.is_some() {
                            saw_other_partial = true;
                        }
                    }
                    Ok(ControlFlow::Continue(()))
                })?;
                if confirmed {
                    found_owned.push(label_name.to_owned());
                } else if let Some(rep_id) = first_rep {
                    fast_probes.push((label_name.to_owned(), rep_id));
                } else if saw_other_partial {
                    return Ok(None);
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
