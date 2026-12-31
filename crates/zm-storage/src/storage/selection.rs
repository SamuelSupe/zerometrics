//! PromQL and rollups use the same 16-byte pairs for plain floats. A side
//! record promotes only its own series, even in a mixed selection.
use super::{
    Snapshot, codec,
    head::Head,
    segment::{Buffers, PAGE_KIND_MINIBLOCK, PAGE_KIND_STANDARD, for_each_matching_col, row},
};
use crate::model::{Point, SampleRef, SeriesId};
use anyhow::{Result, ensure};

pub enum Selected {
    Plain(Vec<[u64; 2]>),
    Detailed(Vec<Point>),
}

impl Selected {
    pub fn histogram(&self) -> bool {
        match self {
            Self::Plain(_) => false,
            Self::Detailed(v) => v.first().is_some_and(|p| p.as_ref().histogram().is_some()),
        }
    }

    pub(super) fn detailed(&mut self) -> &mut Vec<Point> {
        if let Self::Plain(values) = self {
            *self = Self::Detailed(
                values
                    .iter()
                    .map(|&[t, bits]| Point {
                        ts: t as i64,
                        bits,
                        detail: Box::default(),
                    })
                    .collect(),
            );
        }
        let Self::Detailed(points) = self else {
            unreachable!()
        };
        points
    }

    fn miniblock_column(
        &mut self,
        view: &codec::miniblock::MiniPageView<'_>,
        col_idx: usize,
        lo: i64,
        hi: i64,
        left: &mut usize,
    ) -> Result<()> {
        match self {
            Self::Plain(v) => {
                let n = v.len();
                view.decode_series(col_idx, lo, hi, v, false)?;
                charge(left, 16 * (v.len() - n))
            }
            Self::Detailed(v) => {
                let n = v.len();
                view.decode_series(col_idx, lo, hi, v, false)?;
                charge(left, 16 * (v.len() - n))
            }
        }
    }

    fn column(&mut self, data: &[u8], lo: i64, hi: i64, left: &mut usize) -> Result<()> {
        if let Self::Plain(v) = self
            && codec::plain(data)
        {
            let n = v.len();
            codec::decode_selected(data, lo, hi, v, false)?;
            return charge(left, 16 * (v.len() - n));
        }
        let v = self.detailed();
        let n = v.len();
        codec::decode(data, lo, hi, v)?;
        charge(left, v[n..].iter().map(|p| 16 + p.detail.len()).sum())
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
            Self::Plain(v) => {
                if !crate::kernel::ordered(v) {
                    v.sort_unstable_by_key(|p| p[0] as i64)
                }
            }
            Self::Detailed(v) => {
                if !v.is_sorted_by_key(|p| p.ts) {
                    v.sort_unstable_by_key(|p| p.ts)
                }
            }
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Plain(v) => v.len(),
            Self::Detailed(v) => v.len(),
        }
    }
}

pub use crate::model::SelectionLimit;
fn charge(left: &mut usize, n: usize) -> Result<()> {
    ensure!(n <= *left, SelectionLimit::Memory);
    *left -= n;
    Ok(())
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
                rows.iter().map(|row| row.len() as u64).sum(),
            )?;
        }
        Ok(rows)
    }

    /// Keep the original Delta intervals until every readable replica has
    /// contributed its prefix. An empty interval can still supply a missing
    /// predecessor to another replica.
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
        let mut result = self.replica_rows_from(ids, from, hi, budget, check)?;
        for row in &mut result {
            row.2 = floor;
        }
        Ok(result)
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
        let mut before = vec![None; ids.len()];
        let mut deltas = vec![];
        let mut prior = vec![];
        for (i, (&id, row)) in ids.iter().zip(&rows).enumerate() {
            if matches!(row,Selected::Detailed(v) if v.first().is_some_and(|p|p.as_ref().is_delta()))
            {
                deltas.push((i, id));
            } else if row.histogram() || row.len() == 0 {
                prior.push((i, id));
            }
        }
        if !prior.is_empty() {
            let keys = prior.iter().map(|&(_, id)| id).collect::<Vec<_>>();
            for ((i, id), previous) in prior.into_iter().zip(self.previous(&keys, floor)?) {
                if let Some(p) = previous {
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
            let keys = deltas.iter().map(|&(_, id)| id).collect::<Vec<_>>();
            if let Some(end) = floor.checked_sub(1) {
                let prefix = self.select_rows(&keys, i64::MIN, end.min(hi), &mut left, &check)?;
                for (&(idx, _), mut previous) in deltas.iter().zip(prefix) {
                    let history = previous.detailed();
                    history.append(rows[idx].detailed());
                    rows[idx] = previous;
                }
            }
            if let Some(anchor) = &self.state.boundary {
                let mut bbuf = Buffers::default();
                self.core.blocks.visit_pages(
                    anchor,
                    &keys,
                    i64::MIN,
                    hi,
                    &mut bbuf,
                    &self.core.stats,
                    &check,
                    |page, _idx, ks, ks_len| match page.kind {
                        PAGE_KIND_STANDARD => for_each_matching_col(
                            page.kind,
                            &page.raw,
                            page.series_count,
                            &keys,
                            ks,
                            ks_len,
                            |k, col_idx| {
                                let mut r = Selected::Detailed(vec![]);
                                r.column(
                                    row(&page.raw, page.series_count, col_idx)?,
                                    i64::MIN,
                                    hi,
                                    &mut left,
                                )?;
                                ensure!(r.len() <= 1, "multiple Delta anchors");
                                before[deltas[k].0] = r.detailed().pop();
                                Ok(())
                            },
                        ),
                        PAGE_KIND_MINIBLOCK => {
                            let view = codec::miniblock::MiniPageView::parse(&page.raw)?;
                            for_each_matching_col(
                                page.kind,
                                &page.raw,
                                page.series_count,
                                &keys,
                                ks,
                                ks_len,
                                |k, col_idx| {
                                    let mut r = Selected::Detailed(vec![]);
                                    r.miniblock_column(&view, col_idx, i64::MIN, hi, &mut left)?;
                                    ensure!(r.len() <= 1, "multiple Delta anchors");
                                    before[deltas[k].0] = r.detailed().pop();
                                    Ok(())
                                },
                            )
                        }
                        k => anyhow::bail!("unknown page kind {k}"),
                    },
                )?;
            }
        }
        Ok(rows
            .into_iter()
            .zip(before)
            .map(|(row, prior)| (row, prior, floor))
            .collect())
    }

    /// Windows may read older sealed values that have expired from the raw
    /// query API. Their counter baselines must use the same cumulative prefix
    /// as the first returned Delta, including corrections to earlier intervals.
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
        let deltas: Vec<_> = ids
            .iter()
            .zip(&rows)
            .enumerate()
            .filter_map(|(i, (&id, row))| {
                if let Selected::Detailed(v) = row
                    && v.first().is_some_and(|p| p.as_ref().is_delta())
                {
                    Some((i, id))
                } else {
                    None
                }
            })
            .collect();
        if deltas.is_empty() {
            return Ok(rows);
        }
        // A late delta may change every later value. Include the retained
        // cumulative anchor and the prefix, but avoid reading the range twice.
        for chunk in deltas.chunks(prefix_batch) {
            let keys: Vec<_> = chunk.iter().map(|&(_, id)| id).collect();
            let mut scratch = budget;
            let mut prefix = if let Some(before) = lo.checked_sub(1) {
                self.select_rows(&keys, i64::MIN, before, &mut scratch, &check)?
            } else {
                (0..keys.len())
                    .map(|_| Selected::Plain(Vec::new()))
                    .collect()
            };
            if let Some(boundary) = &self.state.boundary {
                let mut bbuf = Buffers::default();
                self.core.blocks.visit_pages(
                    boundary,
                    &keys,
                    i64::MIN,
                    hi,
                    &mut bbuf,
                    &self.core.stats,
                    &check,
                    |page, _idx, ks, ks_len| match page.kind {
                        PAGE_KIND_STANDARD => for_each_matching_col(
                            page.kind,
                            &page.raw,
                            page.series_count,
                            &keys,
                            ks,
                            ks_len,
                            |k, col_idx| {
                                prefix[k].column(
                                    row(&page.raw, page.series_count, col_idx)?,
                                    i64::MIN,
                                    hi,
                                    &mut scratch,
                                )?;
                                prefix[k].order();
                                Ok(())
                            },
                        ),
                        PAGE_KIND_MINIBLOCK => {
                            let view = codec::miniblock::MiniPageView::parse(&page.raw)?;
                            for_each_matching_col(
                                page.kind,
                                &page.raw,
                                page.series_count,
                                &keys,
                                ks,
                                ks_len,
                                |k, col_idx| {
                                    prefix[k].miniblock_column(
                                        &view,
                                        col_idx,
                                        i64::MIN,
                                        hi,
                                        &mut scratch,
                                    )?;
                                    prefix[k].order();
                                    Ok(())
                                },
                            )
                        }
                        k => anyhow::bail!("unknown page kind {k}"),
                    },
                )?;
            }
            for (&(idx, _), mut history) in chunk.iter().zip(prefix) {
                let previous = history.detailed();
                let n = previous.len();
                let selected = rows[idx].detailed();
                previous.append(selected);
                crate::delta::accumulate(previous)?;
                *selected = previous.split_off(n);
                on_delta(idx, previous.pop());
            }
        }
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
        let mut rows: Vec<_> = (0..ids.len())
            .map(|_| Selected::Plain(Vec::new()))
            .collect();
        if lo > hi || ids.is_empty() {
            return Ok(rows);
        }
        let mut buf = Buffers::for_snapshot(self);
        // Segment-Major scan routed through the unified Blocks page cache with
        // coalesced cold pread, posix_fadvise prefetch, and on-demand single-series decode.
        for seg in &self.state.segments {
            if seg.part.max < lo || seg.part.min > hi {
                continue;
            }
            check()?;
            self.core.blocks.visit_pages(
                seg,
                ids,
                lo,
                hi,
                &mut buf,
                &self.core.stats,
                check,
                |page, _idx, ks, ks_len| match page.kind {
                    PAGE_KIND_STANDARD => for_each_matching_col(
                        page.kind,
                        &page.raw,
                        page.series_count,
                        ids,
                        ks,
                        ks_len,
                        |k, col_idx| {
                            rows[k].column(
                                row(&page.raw, page.series_count, col_idx)?,
                                lo,
                                hi,
                                left,
                            )
                        },
                    ),
                    PAGE_KIND_MINIBLOCK => {
                        let view = codec::miniblock::MiniPageView::parse(&page.raw)?;
                        for_each_matching_col(
                            page.kind,
                            &page.raw,
                            page.series_count,
                            ids,
                            ks,
                            ks_len,
                            |k, col_idx| rows[k].miniblock_column(&view, col_idx, lo, hi, left),
                        )
                    }
                    k => anyhow::bail!("unknown page kind {k}"),
                },
            )?;
        }
        let mut scan = |head: &Head, bound: usize| -> Result<()> {
            for (i, (&id, row)) in ids.iter().zip(&mut rows).enumerate() {
                if i % 64 == 0 {
                    check()?;
                }
                let start = row.len();
                let mut exhausted = false;
                head.visit(id, bound, lo, hi, |p, _| {
                    let n = 16 + p.detail.len();
                    if n > *left {
                        exhausted = true;
                        return false;
                    }
                    *left -= n;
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
            let head = head.read();
            scan(&head, head.len())?;
        }
        scan(&self.state.head.read(), self.state.limit)?;
        for row in &mut rows {
            row.order()
        }
        Ok(rows)
    }
}
