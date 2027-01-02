//! PromQL and rollups share 16-byte pairs for plain floats; side records promote only their series.
use super::{
    Snapshot, codec,
    codec::{
        DetailedColumn,
        miniblock::{MiniCursor, MiniPageView},
    },
    floats::Column,
    head::Head,
    segment::{
        Buffers, HitKsIter, PAGE_KIND_MINIBLOCK, PAGE_KIND_STANDARD, PageRef,
        cache::{Blocks, CachedPage, DecodedCol},
        for_each_matching_col, row, row_range,
    },
};
use crate::model::{Point, SampleRef, SeriesId};
use anyhow::{Result, ensure};
use rayon::prelude::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

pub use crate::model::SelectionLimit;

const PAR_SELECT_MIN: usize = 4_096;
const PAR_SELECT_CHUNK: usize = 2_048;
const PAR_SELECT_WAVE: usize = PAR_SELECT_CHUNK * 8;

pub enum Selected {
    Plain(Vec<[u64; 2]>),
    Detailed(Vec<Point>),
}
impl Selected {
    pub fn histogram(&self) -> bool {
        matches!(self, Self::Detailed(v) if v.first().is_some_and(|p| p.as_ref().histogram().is_some()))
    }
    pub(super) fn detailed(&mut self) -> &mut Vec<Point> {
        if let Self::Plain(vals) = self {
            *self = Self::Detailed(
                vals.iter()
                    .map(|&[t, bits]| Point {
                        ts: t as i64,
                        bits,
                        detail: Box::default(),
                    })
                    .collect(),
            );
        }
        match self {
            Self::Detailed(v) => v,
            _ => unreachable!(),
        }
    }
    fn decode_mini(
        &mut self,
        view: MiniPageView<'_>,
        cur: &mut MiniCursor,
        col: usize,
        (lo, hi): (i64, i64),
        charge: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        let before = self.len();
        match self {
            Self::Plain(v) => view.decode_series_cursor(col, Some(cur), lo, hi, v, false)?,
            Self::Detailed(v) => view.decode_series_cursor(col, Some(cur), lo, hi, v, false)?,
        }
        charge(16 * (self.len() - before))
    }
    fn decode_cached_detailed(
        &mut self,
        page_raw: &[u8],
        dc: &DetailedColumn,
        (lo, hi): (i64, i64),
        charge: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        let range = dc.slice_range(lo, hi);
        if range.is_empty() {
            return Ok(());
        }
        let bytes: usize = dc.detail_spans[range.clone()]
            .iter()
            .map(|&(_, len)| 16 + len as usize)
            .sum();
        charge(bytes)?;
        let v = self.detailed();
        v.reserve(range.len());
        for i in range {
            let (off, len) = dc.detail_spans[i];
            let detail: Box<[u8]> = if len == 0 {
                Box::default()
            } else {
                page_raw[off as usize..off as usize + len as usize].into()
            };
            v.push(Point {
                ts: dc.times[i],
                bits: dc.bits[i],
                detail,
            });
        }
        Ok(())
    }
    fn decode_cached_plain(
        &mut self,
        col: &Column,
        (lo, hi): (i64, i64),
        charge: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Plain(v) => {
                let before = v.len();
                col.append_range_pairs(lo, hi, v);
                charge(16 * (v.len() - before))
            }
            Self::Detailed(v) => {
                let mut pairs = Vec::new();
                col.append_range_pairs(lo, hi, &mut pairs);
                charge(16 * pairs.len())?;
                v.reserve(pairs.len());
                v.extend(pairs.into_iter().map(|[t, bits]| Point {
                    ts: t as i64,
                    bits,
                    detail: Box::default(),
                }));
                Ok(())
            }
        }
    }
    fn decode_std(
        &mut self,
        data: &[u8],
        (lo, hi): (i64, i64),
        charge: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if let Self::Plain(v) = self
            && codec::plain(data)
        {
            let n = v.len();
            codec::decode_selected(data, lo, hi, v, false)?;
            return charge(16 * (v.len() - n));
        }
        let v = self.detailed();
        let n = v.len();
        codec::decode(data, lo, hi, v)?;
        charge(v[n..].iter().map(|p| 16 + p.detail.len()).sum())
    }
    fn add(&mut self, p: SampleRef<'_>) {
        if let Self::Plain(v) = self
            && p.detail.is_empty()
        {
            v.push([p.ts as u64, p.bits]);
        } else {
            self.detailed().push(p.to_owned());
        }
    }
    fn order(&mut self) {
        match self {
            Self::Plain(v) if !crate::kernel::ordered(v) => v.sort_unstable_by_key(|p| p[0] as i64),
            Self::Detailed(v) if !v.is_sorted_by_key(|p| p.ts) => v.sort_unstable_by_key(|p| p.ts),
            _ => {}
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Plain(v) => v.len(),
            Self::Detailed(v) => v.len(),
        }
    }
}

#[inline]
fn charge_atomic(left: &AtomicUsize, n: usize) -> Result<()> {
    if n == 0 {
        return Ok(());
    }
    left.try_update(Relaxed, Relaxed, |rem| rem.checked_sub(n))
        .map_err(|_| anyhow::Error::new(SelectionLimit::Memory))?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn decode_cached_page(
    blocks: &Blocks,
    key: (u64, u64),
    page: &Arc<CachedPage>,
    ids: &[SeriesId],
    ks: HitKsIter<'_>,
    ks_len: usize,
    range: (i64, i64),
    mut on_col: impl FnMut(usize, &mut dyn FnMut(&mut Selected) -> Result<()>) -> Result<()>,
    charge: &mut impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let pref = PageRef::from_cached(page);
    match page.kind {
        PAGE_KIND_STANDARD => {
            let cache_detailed = blocks.is_enabled();
            let mut new_detailed: Vec<(usize, Arc<DetailedColumn>)> = Vec::new();
            for_each_matching_col(pref, ids, ks, ks_len, |k, col| {
                if let Some(decoded) = page.decoded_col(col) {
                    match decoded {
                        DecodedCol::Detailed(dc) => {
                            return on_col(k, &mut |dst| {
                                dst.decode_cached_detailed(&page.raw, dc, range, charge)
                            });
                        }
                        DecodedCol::Plain(c) => {
                            return on_col(k, &mut |dst| dst.decode_cached_plain(c, range, charge));
                        }
                        DecodedCol::Unsupported => {
                            let slice = row(&page.raw, page.series_count, col)?;
                            return on_col(k, &mut |dst| dst.decode_std(slice, range, charge));
                        }
                    }
                }
                let col_range = row_range(&page.raw, page.series_count, col)?;
                let slice = &page.raw[col_range.clone()];
                if cache_detailed && !codec::plain(slice) {
                    let dc = Arc::new(codec::decode_detailed_column(&page.raw, col_range)?);
                    on_col(k, &mut |dst| {
                        dst.decode_cached_detailed(&page.raw, &dc, range, charge)
                    })?;
                    new_detailed.push((col, dc));
                    return Ok(());
                }
                on_col(k, &mut |dst| dst.decode_std(slice, range, charge))
            })?;
            if !new_detailed.is_empty() {
                blocks.cache_detailed_cols(key, page, new_detailed);
            }
            Ok(())
        }
        PAGE_KIND_MINIBLOCK => {
            let (view, mut cur) = (
                page.mini_view().expect("validated MiniHeader"),
                MiniCursor::default(),
            );
            for_each_matching_col(pref, ids, ks, ks_len, |k, col| {
                if let Some(DecodedCol::Plain(c)) = page.decoded_col(col) {
                    return on_col(k, &mut |dst| dst.decode_cached_plain(c, range, charge));
                }
                on_col(k, &mut |dst| {
                    dst.decode_mini(view, &mut cur, col, range, charge)
                })
            })
        }
        k => anyhow::bail!("unknown page kind {k}"),
    }
}

/// Accumulate a Delta series using its pre-`lo` `prefix` and optional expired `boundary` anchor,
/// preserving `ts` ordering for `delta::accumulate` without leaking expired anchors into `selected`.
pub(super) fn accumulate_delta_series(
    prefix: &mut Vec<Point>,
    boundary: Option<Point>,
    selected: &mut Vec<Point>,
) -> Result<Option<Point>> {
    if let Some(b) = boundary {
        prefix.push(b);
    }
    if !prefix.is_sorted_by_key(|p| p.ts) {
        prefix.sort_unstable_by_key(|p| p.ts);
    }
    if prefix
        .last()
        .is_none_or(|p| selected.first().is_none_or(|s| p.ts <= s.ts))
    {
        let n = prefix.len();
        prefix.append(selected);
        crate::delta::accumulate(prefix)?;
        *selected = prefix.split_off(n);
        return Ok(prefix.pop());
    }
    let mut tagged: Vec<_> = prefix
        .drain(..)
        .map(|p| (p, false))
        .chain(selected.drain(..).map(|p| (p, true)))
        .collect();
    tagged.sort_by_key(|(p, sel)| (p.ts, *sel));
    let (mut pts, flags): (Vec<_>, Vec<_>) = tagged.into_iter().unzip();
    crate::delta::accumulate(&mut pts)?;
    let (mut prev, mut seen_sel) = (None, false);
    for (p, sel) in pts.into_iter().zip(flags) {
        if sel {
            seen_sel = true;
            selected.push(p);
        } else if !seen_sel {
            prev = Some(p);
        }
    }
    Ok(prev)
}

impl Snapshot {
    pub fn query_rows(
        &self,
        ids: &[SeriesId],
        lo: i64,
        hi: i64,
        budget: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<Selected>> {
        let rows =
            self.accumulated_rows(ids, self.retained(lo)..=hi, budget, check, 64, |_, _| {})?;
        if self.config().quotas.query_max_samples.is_some() {
            self.cold.samples(
                &self.config().quotas,
                rows.iter().map(|r| r.len() as u64).sum(),
            )?;
        }
        Ok(rows)
    }

    pub fn replica_rows(
        &self,
        ids: &[SeriesId],
        lo: i64,
        hi: i64,
        budget: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<(Selected, Option<Point>, i64)>> {
        let floor = self.retained(lo);
        let from = self
            .config()
            .cluster_ha
            .as_ref()
            .map_or(floor, |h| h.start(floor));
        let mut res = self.replica_rows_from(ids, from, hi, budget, check)?;
        res.iter_mut().for_each(|r| r.2 = floor);
        Ok(res)
    }

    pub(super) fn replica_rows_from(
        &self,
        ids: &[SeriesId],
        floor: i64,
        hi: i64,
        budget: usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<(Selected, Option<Point>, i64)>> {
        let mut left = budget;
        let mut rows = self.select_rows(ids, floor, hi, &mut left, &check)?;
        let (mut before, mut deltas, mut prior) = (vec![None; ids.len()], Vec::new(), Vec::new());
        for (i, (&id, row)) in ids.iter().zip(&rows).enumerate() {
            if matches!(row, Selected::Detailed(v) if v.first().is_some_and(|p| p.as_ref().is_delta()))
            {
                deltas.push((i, id));
            } else if row.histogram() || row.len() == 0 {
                prior.push((i, id));
            }
        }
        if !prior.is_empty() {
            let keys: Vec<_> = prior.iter().map(|&(_, id)| id).collect();
            for ((i, id), prev) in prior.into_iter().zip(self.previous(&keys, floor)?) {
                if let Some(p) = prev {
                    if p.as_ref().is_delta() {
                        deltas.push((i, id));
                    } else if p.ts >= self.retained(i64::MIN) && p.as_ref().histogram().is_some() {
                        before[i] = Some(p);
                    }
                }
            }
        }
        if !deltas.is_empty() {
            deltas.sort_unstable_by_key(|&(_, id)| id);
            let keys: Vec<_> = deltas.iter().map(|&(_, id)| id).collect();
            if let Some(end) = floor.checked_sub(1) {
                for (&(idx, _), mut prev) in deltas.iter().zip(self.select_rows(
                    &keys,
                    i64::MIN,
                    end.min(hi),
                    &mut left,
                    &check,
                )?) {
                    prev.detailed().append(rows[idx].detailed());
                    rows[idx] = prev;
                }
            }
            for (&(idx, _), anc) in deltas
                .iter()
                .zip(self.load_boundary_anchors(&keys, hi, &mut left, &check)?)
            {
                if anc.is_some() {
                    before[idx] = anc;
                }
            }
        }
        Ok(rows
            .into_iter()
            .zip(before)
            .map(|(r, p)| (r, p, floor))
            .collect())
    }

    fn load_boundary_anchors(
        &self,
        keys: &[SeriesId],
        hi: i64,
        left: &mut usize,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<Option<Point>>> {
        let mut anchors = vec![None; keys.len()];
        let Some(boundary) = &self.state.boundary else {
            return Ok(anchors);
        };
        let mut bbuf = Buffers::default();
        self.core.blocks.visit_pages(
            boundary,
            keys,
            (i64::MIN, hi),
            &mut bbuf,
            &self.core.stats,
            check,
            true,
            |page, idx, ks, ks_len| {
                let mut charge = |n: usize| {
                    ensure!(n <= *left, SelectionLimit::Memory);
                    *left -= n;
                    Ok(())
                };
                decode_cached_page(
                    &self.core.blocks,
                    (boundary.cache_id, idx.offset),
                    page,
                    keys,
                    ks,
                    ks_len,
                    (i64::MIN, hi),
                    |k, dec| {
                        let mut r = Selected::Detailed(Vec::new());
                        dec(&mut r)?;
                        ensure!(r.len() <= 1, "multiple Delta anchors");
                        anchors[k] = r.detailed().pop();
                        Ok(())
                    },
                    &mut charge,
                )
            },
        )?;
        Ok(anchors)
    }

    pub(super) fn accumulated_rows(
        &self,
        ids: &[SeriesId],
        range: std::ops::RangeInclusive<i64>,
        budget: usize,
        check: impl Fn() -> Result<()>,
        prefix_batch: usize,
        mut on_delta: impl FnMut(usize, Option<Point>),
    ) -> Result<Vec<Selected>> {
        let (lo, hi) = range.into_inner();
        let mut left = budget;
        let mut rows = self.select_rows(ids, lo, hi, &mut left, &check)?;
        let deltas: Vec<_> = ids.iter().zip(&rows).enumerate().filter_map(|(i, (&id, r))| {
            matches!(r, Selected::Detailed(v) if v.first().is_some_and(|p| p.as_ref().is_delta())).then_some((i, id))
        }).collect();
        for chunk in deltas.chunks(prefix_batch) {
            let keys: Vec<_> = chunk.iter().map(|&(_, id)| id).collect();
            let mut scratch = budget;
            let prefix = match lo.checked_sub(1) {
                Some(before) => self.select_rows(&keys, i64::MIN, before, &mut scratch, &check)?,
                None => (0..keys.len())
                    .map(|_| Selected::Plain(Vec::new()))
                    .collect(),
            };
            let anchors = self.load_boundary_anchors(&keys, hi, &mut scratch, &check)?;
            for ((&(idx, _), mut hist), anc) in chunk.iter().zip(prefix).zip(anchors) {
                on_delta(
                    idx,
                    accumulate_delta_series(hist.detailed(), anc, rows[idx].detailed())?,
                );
            }
        }
        Ok(rows)
    }

    fn select_rows_slice(
        &self,
        ids: &[SeriesId],
        lo: i64,
        hi: i64,
        left: &AtomicUsize,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<Selected>> {
        let (mut rows, mut buf) = (
            (0..ids.len())
                .map(|_| Selected::Plain(Vec::new()))
                .collect::<Vec<_>>(),
            Buffers::for_snapshot(self),
        );
        for seg in &self.state.segments {
            if seg.part.max < lo || seg.part.min > hi {
                continue;
            }
            check()?;
            self.core.blocks.visit_pages(
                seg,
                ids,
                (lo, hi),
                &mut buf,
                &self.core.stats,
                check,
                true,
                |page, idx, ks, ks_len| {
                    let mut charge = |n: usize| charge_atomic(left, n);
                    decode_cached_page(
                        &self.core.blocks,
                        (seg.cache_id, idx.offset),
                        page,
                        ids,
                        ks,
                        ks_len,
                        (lo, hi),
                        |k, dec| dec(&mut rows[k]),
                        &mut charge,
                    )
                },
            )?;
        }
        let mut scan = |head: &Head, bound: usize| -> Result<()> {
            for (i, (&id, row)) in ids.iter().zip(&mut rows).enumerate() {
                if i.is_multiple_of(64) {
                    check()?;
                }
                let (start, mut exhausted) = (row.len(), false);
                head.visit(id, bound, lo, hi, |p, _| {
                    if charge_atomic(left, 16 + p.detail.len()).is_err() {
                        exhausted = true;
                        return false;
                    }
                    row.add(p);
                    true
                });
                ensure!(!exhausted, SelectionLimit::Memory);
                match row {
                    Selected::Plain(v) => v[start..].reverse(),
                    Selected::Detailed(v) => v[start..].reverse(),
                }
            }
            Ok(())
        };
        for (_, head) in &self.state.frozen {
            let h = head.read();
            scan(&h, h.len())?;
        }
        scan(&self.state.head.read(), self.state.limit)?;
        rows.iter_mut().for_each(Selected::order);
        Ok(rows)
    }

    fn select_rows(
        &self,
        ids: &[SeriesId],
        lo: i64,
        hi: i64,
        left: &mut usize,
        check: &impl Fn() -> Result<()>,
    ) -> Result<Vec<Selected>> {
        ensure!(
            ids.windows(2).all(|p| p[0] < p[1]),
            "storage requires sorted, unique series"
        );
        if lo > hi || ids.is_empty() {
            return Ok((0..ids.len())
                .map(|_| Selected::Plain(Vec::new()))
                .collect());
        }
        let budget = AtomicUsize::new(*left);
        let out = if ids.len() >= PAR_SELECT_MIN {
            let mut rows = Vec::with_capacity(ids.len());
            for wave in ids.chunks(PAR_SELECT_WAVE) {
                check()?;
                for part in wave
                    .par_chunks(PAR_SELECT_CHUNK)
                    .map(|c| self.select_rows_slice(c, lo, hi, &budget, &|| Ok(())))
                    .collect::<Result<Vec<_>>>()?
                {
                    rows.extend(part);
                }
            }
            Ok(rows)
        } else {
            self.select_rows_slice(ids, lo, hi, &budget, check)
        };
        *left = budget.load(Relaxed);
        out
    }
}
