//! Bounded view over plain float columns for the PromQL batch evaluator.
use super::{Database, Snapshot, Stats, head::Head, segment::Buffers};
use crate::{catalog::Catalog, kernel};
use anyhow::{Context, Result, ensure};
use std::{
    ops::Range,
    sync::{Arc, OnceLock},
};

#[derive(Debug, thiserror::Error)]
#[error("sample requires the upstream iterator")]
pub struct Unsupported;

#[cfg(test)]
mod tests;

enum Values {
    Words(Box<[u64]>),
    Packed(Changes),
}
struct Changes {
    base: u64,
    offset: u8,
    width: u8,
    data: Box<[u8]>,
}
impl Changes {
    #[inline]
    fn packed(&self) -> kernel::Packed<'_> {
        kernel::Packed {
            first: 0,
            step: 0,
            base: self.base,
            width: self.width as usize,
            offset: self.offset as usize,
            data: &self.data,
        }
    }
    fn deltas(&self, r: &Range<usize>, first: i64, stride: i64) -> kernel::Packed<'_> {
        let (w, empty, from) = (
            self.width as usize,
            r.is_empty() || r.end <= 1,
            r.start.saturating_sub(1),
        );
        kernel::Packed {
            first: if empty {
                first
            } else {
                first.wrapping_add(if r.start == 0 { stride } else { 0 })
            } as u64,
            step: stride as u64,
            base: self.base,
            width: w,
            offset: self.offset as usize,
            data: if empty {
                &[]
            } else {
                &self.data[from * w..(r.end - 1) * w]
            },
        }
    }
}

pub struct Column {
    first: i64,
    stride: i64,
    times: Box<[i64]>,
    len: usize,
    values: Values,
    ascending: bool,
    vector_extrema: bool,
    exact_sum: OnceLock<bool>,
}
impl Column {
    pub(super) fn new(pairs: &[[u64; 2]]) -> Option<Self> {
        let (first, (stride, mut vals)) = (pairs.first()?[0] as i64, kernel::query::gather(pairs)?);
        let mut col = Self::from_values(first, stride, &mut vals, None)?;
        if stride == 0 {
            col.times = pairs.iter().map(|v| v[0] as i64).collect();
        }
        Some(col)
    }
    pub(super) fn from_values(
        first: i64,
        stride: i64,
        values: &mut Vec<u64>,
        encoded: Option<kernel::Packed<'_>>,
    ) -> Option<Self> {
        let exact_sum = OnceLock::new();
        let (flags, len, values) = match encoded {
            Some(c) => {
                let len = c.data.len() / c.width + 1;
                let f = match c.classify() {
                    Some((f, exact)) => {
                        exact_sum.set(exact).unwrap();
                        f
                    }
                    None => {
                        values.clear();
                        values.reserve(len);
                        values.push(c.base);
                        c.append_values(values);
                        kernel::float_flags(values)?
                    }
                };
                (
                    f,
                    len,
                    Values::Packed(Changes {
                        base: c.base,
                        offset: c.offset as u8,
                        width: c.width as u8,
                        data: c.data.into(),
                    }),
                )
            }
            None => (
                kernel::float_flags(values)?,
                values.len(),
                Values::Words(std::mem::take(values).into_boxed_slice()),
            ),
        };
        Some(Self {
            first,
            stride,
            times: Box::default(),
            len,
            values,
            ascending: flags.ascending,
            vector_extrema: flags.vector_extrema,
            exact_sum,
        })
    }
    pub(super) fn bytes(&self) -> usize {
        size_of::<Self>()
            + 32
            + 8 * self.times.len()
            + match &self.values {
                Values::Words(w) => 8 * w.len(),
                Values::Packed(c) => c.data.len(),
            }
    }
    #[inline]
    fn time(&self, i: usize) -> i64 {
        if self.stride == 0 {
            self.times[i]
        } else {
            self.first + self.stride * i as i64
        }
    }
    fn cut(&self, t: i64) -> usize {
        if t < self.first {
            0
        } else if self.stride == 0 {
            self.times.partition_point(|&v| v <= t)
        } else {
            ((t.saturating_sub(self.first) / self.stride) as usize + 1).min(self.len)
        }
    }
    fn slice<'a>(&'a self, r: Range<usize>, scratch: &'a mut Vec<u64>) -> &'a [u64] {
        match &self.values {
            Values::Words(w) => &w[r],
            Values::Packed(c) => {
                scratch.clear();
                if !r.is_empty() {
                    if r.start == 0 {
                        scratch.push(c.base);
                    }
                    c.deltas(&r, self.time(r.start), self.stride)
                        .append_values(scratch);
                }
                scratch
            }
        }
    }
}

pub struct Span {
    column: Arc<Column>,
    bounds: Range<usize>,
}
impl Span {
    #[inline]
    pub fn time(&self, i: usize) -> i64 {
        self.column.time(self.bounds.start + i)
    }
    pub fn stride(&self) -> i64 {
        self.column.stride
    }
    pub fn ascending(&self) -> bool {
        self.column.ascending
    }
    pub fn vector_extrema(&self) -> bool {
        self.column.vector_extrema
    }
    pub fn len(&self) -> usize {
        self.bounds.len()
    }
    pub fn is_empty(&self) -> bool {
        self.bounds.is_empty()
    }
    pub fn exact_sum(&self, s: &mut Vec<u64>) -> bool {
        let c = &self.column;
        *c.exact_sum
            .get_or_init(|| c.vector_extrema && kernel::query::exact_integers(c.slice(0..c.len, s)))
    }
    pub fn bits<'a>(&'a self, s: &'a mut Vec<u64>) -> &'a [u64] {
        self.column.slice(self.bounds.clone(), s)
    }
    #[inline]
    pub fn word(&self, i: usize) -> u64 {
        let i = i + self.bounds.start;
        match &self.column.values {
            Values::Words(w) => w[i],
            Values::Packed(c) => c.packed().word(i),
        }
    }
    pub fn packed(&self) -> Option<(kernel::Packed<'_>, usize)> {
        let Values::Packed(c) = &self.column.values else {
            return None;
        };
        (self.vector_extrema() && kernel::packed::enabled())
            .then(|| (c.packed(), self.bounds.start))
    }
    pub fn append_to(&self, pts: &mut Vec<[u64; 2]>) {
        if self.bounds.is_empty() {
            return;
        }
        match &self.column.values {
            Values::Words(w) => pts.extend(
                self.bounds
                    .clone()
                    .map(|i| [self.column.time(i) as u64, w[i]]),
            ),
            Values::Packed(c) => {
                let first = self.time(0);
                if self.bounds.start == 0 {
                    pts.push([first as u64, c.base]);
                }
                c.deltas(&self.bounds, first, self.stride()).append(pts);
            }
        }
    }
}

#[derive(Default)]
pub struct Row {
    base: Option<Span>,
    rest: Vec<[u64; 2]>,
}
pub struct WindowInput<'a> {
    pairs: &'a [[u64; 2]],
    sealed: Option<Span>,
}
impl WindowInput<'_> {
    pub fn pairs(&self) -> &[[u64; 2]] {
        self.pairs
    }
    pub fn into_span(self) -> Result<Span> {
        match self.sealed {
            Some(s) => Ok(s),
            None => Ok(Span {
                column: Arc::new(Column::new(self.pairs).context(Unsupported)?),
                bounds: 0..self.pairs.len(),
            }),
        }
    }
}
impl Row {
    pub fn input(self, scratch: &mut Vec<[u64; 2]>) -> Option<WindowInput<'_>> {
        if let Some(base) = self.base {
            scratch.clear();
            base.append_to(scratch);
            if self.rest.is_empty() {
                return Some(WindowInput {
                    pairs: scratch,
                    sealed: Some(base),
                });
            }
            scratch.extend_from_slice(&self.rest);
        } else if self.rest.is_empty() {
            return None;
        } else {
            *scratch = self.rest;
        }
        if !kernel::ordered(scratch) {
            scratch.sort_unstable_by_key(|p| p[0] as i64);
        }
        Some(WindowInput {
            pairs: scratch,
            sealed: None,
        })
    }
    fn finish(self, s: &mut Vec<[u64; 2]>) -> Result<Option<Span>> {
        if self.rest.is_empty() {
            Ok(self.base)
        } else {
            self.input(s).map(WindowInput::into_span).transpose()
        }
    }
}

impl Snapshot {
    pub fn query_stats(&self) -> &Stats {
        &self.core.stats
    }
    pub fn with_catalog<T>(&self, f: impl FnOnce(&Catalog) -> T) -> T {
        f(&self.core.catalog.read())
    }
    pub fn float_spans(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        rem: &mut usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<Option<Span>>> {
        let mut s = vec![];
        self.float_rows(ids, lo, hi, rem, check)?
            .into_iter()
            .map(|r| r.finish(&mut s))
            .collect()
    }
    pub fn float_rows(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        rem: &mut usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<Row>> {
        let lo = self.retained(lo);
        let mut rows: Vec<Row> = (0..ids.len()).map(|_| Row::default()).collect();
        if lo > hi {
            return Ok(rows);
        }
        let mut buf = Buffers::for_snapshot(self);
        for seg in &self.state.segments {
            if seg.part.max < lo || seg.part.min > hi {
                continue;
            }
            check()?;
            self.core.blocks.visit(
                seg,
                ids,
                lo..=hi,
                &mut buf,
                &self.core.stats,
                &check,
                |i, c| {
                    let (s, e) = (if lo <= c.first { 0 } else { c.cut(lo - 1) }, c.cut(hi));
                    if s < e {
                        *rem = rem
                            .checked_sub((e - s) * 16)
                            .ok_or(super::SelectionLimit::Memory)?;
                        let span = Span {
                            column: c.clone(),
                            bounds: s..e,
                        };
                        if rows[i].base.is_none() {
                            rows[i].base = Some(span);
                        } else {
                            span.append_to(&mut rows[i].rest);
                        }
                    }
                    Ok(())
                },
            )?;
        }
        let mut visit = |head: &Head, bound: usize| -> Result<()> {
            if head.min > hi || head.max < lo {
                return Ok(());
            }
            for (i, (&id, row)) in ids.iter().zip(&mut rows).enumerate() {
                if i % 64 == 0 {
                    check()?;
                }
                let (mut valid, mut exceeded, first) = (true, false, row.rest.len());
                head.visit(id, bound, lo, hi, |p, _| {
                    if !p.detail.is_empty() || *rem < 16 {
                        (exceeded, valid) = (*rem < 16, false);
                        return false;
                    }
                    *rem -= 16;
                    row.rest.push([p.ts as u64, p.bits]);
                    true
                });
                ensure!(!exceeded, super::SelectionLimit::Memory);
                ensure!(valid, Unsupported);
                row.rest[first..].reverse();
            }
            Ok(())
        };
        for (_, h) in &self.state.frozen {
            let head = h.read();
            visit(&head, head.len())?;
        }
        visit(&self.state.head.read(), self.state.limit)?;
        Ok(rows)
    }
}

impl Database {
    pub fn query_block_bytes(&self) -> usize {
        self.inner.core.blocks.bytes()
    }
}

#[cfg(test)]
impl Column {
    pub(super) fn bits_all<'a>(&'a self, s: &'a mut Vec<u64>) -> &'a [u64] {
        self.slice(0..self.len, s)
    }
    pub(super) fn time_at(&self, i: usize) -> i64 {
        self.time(i)
    }
    pub(super) fn cut_at(&self, t: i64) -> usize {
        self.cut(t)
    }
    pub(super) fn slice_range<'a>(&'a self, r: Range<usize>, s: &'a mut Vec<u64>) -> &'a [u64] {
        self.slice(r, s)
    }
    pub(super) fn packed_deltas_len(&self, r: Range<usize>) -> usize {
        let Values::Packed(c) = &self.values else {
            return 0;
        };
        c.deltas(&r, self.first, self.stride).data.len()
    }
}
#[cfg(test)]
impl Database {
    pub(crate) fn decoded_block_columns(&self) -> usize {
        self.inner.core.blocks.decoded_columns_count()
    }
}
