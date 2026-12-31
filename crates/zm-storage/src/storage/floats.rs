//! A bounded view over plain float columns for the PromQL batch evaluator.
//! Always re-read mutable history at the snapshot's publication boundary.
use super::{Database, Snapshot, Stats, head::Head, segment::Buffers};
use crate::{catalog::Catalog, kernel};
use anyhow::{Context, Result, ensure};
#[derive(Debug, thiserror::Error)]
#[error("sample requires the upstream iterator")]
pub struct Unsupported;
use std::{
    ops::Range,
    sync::{Arc, OnceLock},
};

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

    fn deltas(&self, range: &Range<usize>, first: i64, stride: i64) -> kernel::Packed<'_> {
        // The base is the first sample. Changes begin at sample one.
        let width = self.width as usize;
        let from = range.start.saturating_sub(1);
        kernel::Packed {
            first: first.wrapping_add(if range.start == 0 { stride } else { 0 }) as u64,
            step: stride as u64,
            base: self.base,
            width,
            offset: self.offset as usize,
            data: &self.data[from * width..(range.end - 1) * width],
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
        let first = pairs.first()?[0] as i64;
        let (stride, mut values) = kernel::query::gather(pairs)?;
        let mut col = Self::from_values(first, stride, &mut values, None)?;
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
        let (flags, len) = if let Some(c) = encoded {
            let len = c.data.len() / c.width + 1;
            let flags = if let Some((flags, exact)) = c.classify() {
                exact_sum.set(exact).unwrap();
                flags
            } else {
                values.clear();
                values.reserve(len);
                values.push(c.base);
                c.append_values(values);
                kernel::float_flags(values)?
            };
            (flags, len)
        } else {
            (kernel::float_flags(values)?, values.len())
        };
        let values = match encoded {
            Some(c) => Values::Packed(Changes {
                base: c.base,
                offset: c.offset as u8,
                width: c.width as u8,
                data: c.data.into(),
            }),
            _ => Values::Words(std::mem::take(values).into_boxed_slice()),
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
                Values::Words(words) => 8 * words.len(),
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
            return 0;
        }
        if self.stride == 0 {
            return self.times.partition_point(|&v| v <= t);
        }
        ((t.saturating_sub(self.first) / self.stride) as usize + 1).min(self.len)
    }
    /// Exact existence check for at least one sample in `[lo, hi]`, O(1) for regular grids.
    #[inline]
    pub(super) fn has_point_in(&self, lo: i64, hi: i64) -> bool {
        if self.len == 0 || lo > hi || hi < self.first {
            return false;
        }
        if self.stride == 0 {
            let last = self.times[self.len - 1];
            if lo > last {
                return false;
            }
            if lo <= self.first {
                return true;
            }
            let pos = self.times.partition_point(|&t| t < lo);
            pos < self.len && self.times[pos] <= hi
        } else {
            let last = self.first as i128 + self.stride as i128 * (self.len - 1) as i128;
            if (lo as i128) > last {
                return false;
            }
            if lo <= self.first {
                return true;
            }
            let delta = (lo as i128 - self.first as i128) as u128;
            let stride = self.stride as u128;
            let i = delta.div_ceil(stride);
            let ts = self.first as i128 + (i as i128) * (stride as i128);
            ts <= hi as i128
        }
    }
    fn slice<'a>(&'a self, range: Range<usize>, scratch: &'a mut Vec<u64>) -> &'a [u64] {
        match &self.values {
            Values::Words(words) => &words[range],
            Values::Packed(c) => {
                scratch.clear();
                if range.start == 0 {
                    scratch.push(c.base);
                }
                c.deltas(&range, self.time(range.start), self.stride)
                    .append_values(scratch);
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
    pub fn exact_sum(&self, scratch: &mut Vec<u64>) -> bool {
        let col = &self.column;
        *col.exact_sum.get_or_init(|| {
            col.vector_extrema && kernel::query::exact_integers(col.slice(0..col.len, scratch))
        })
    }
    pub fn len(&self) -> usize {
        self.bounds.len()
    }
    pub fn is_empty(&self) -> bool {
        self.bounds.is_empty()
    }
    pub fn bits<'a>(&'a self, scratch: &'a mut Vec<u64>) -> &'a [u64] {
        self.column.slice(self.bounds.clone(), scratch)
    }
    #[inline]
    pub fn word(&self, i: usize) -> u64 {
        let i = i + self.bounds.start;
        match &self.column.values {
            Values::Words(words) => words[i],
            Values::Packed(c) => c.packed().word(i),
        }
    }
    pub fn packed(&self) -> Option<(kernel::Packed<'_>, usize)> {
        let Values::Packed(c) = &self.column.values else {
            return None;
        };
        if !self.vector_extrema() || !kernel::packed::enabled() {
            return None;
        }
        Some((c.packed(), self.bounds.start))
    }
    pub fn append_to(&self, points: &mut Vec<[u64; 2]>) {
        match &self.column.values {
            Values::Words(words) => points.extend(
                self.bounds
                    .clone()
                    .map(|i| [self.column.time(i) as u64, words[i]]),
            ),
            Values::Packed(c) => {
                let first = self.time(0);
                if self.bounds.start == 0 {
                    points.push([first as u64, c.base]);
                }
                c.deltas(&self.bounds, first, self.stride()).append(points);
            }
        }
    }
}

#[derive(Default)]
pub struct Row {
    base: Option<Span>,
    rest: Vec<[u64; 2]>,
}

// Hash and evaluate exactly the same ordered input. Only the evaluator
// needs to gather a merged column. A sealed span is already validated.
pub struct WindowInput<'a> {
    pairs: &'a [[u64; 2]],
    sealed: Option<Span>,
}

impl WindowInput<'_> {
    pub fn pairs(&self) -> &[[u64; 2]] {
        self.pairs
    }

    pub fn into_span(self) -> Result<Span> {
        if let Some(span) = self.sealed {
            return Ok(span);
        }
        Ok(Span {
            column: Arc::new(Column::new(self.pairs).context(Unsupported)?),
            bounds: 0..self.pairs.len(),
        })
    }
}

impl Row {
    pub fn input(self, scratch: &mut Vec<[u64; 2]>) -> Option<WindowInput<'_>> {
        if let Some(base) = self.base {
            // Append in the common time order, reusing one expansion buffer
            // across the scan. An additional segment or a late write can
            // still interleave with the base, even at negative timestamps.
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

    fn finish(self, scratch: &mut Vec<[u64; 2]>) -> Result<Option<Span>> {
        if self.rest.is_empty() {
            return Ok(self.base);
        }
        self.input(scratch).map(WindowInput::into_span).transpose()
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
        remaining: &mut usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<Option<Span>>> {
        let mut scratch = vec![];
        self.float_rows(ids, lo, hi, remaining, check)?
            .into_iter()
            .map(|row| row.finish(&mut scratch))
            .collect()
    }
    pub fn float_rows(
        &self,
        ids: &[u32],
        lo: i64,
        hi: i64,
        remaining: &mut usize,
        check: impl Fn() -> Result<()>,
    ) -> Result<Vec<Row>> {
        let lo = self.retained(lo);
        if lo > hi {
            return Ok((0..ids.len()).map(|_| Row::default()).collect());
        }
        let mut buf = Buffers::for_snapshot(self);
        let mut rows: Vec<Row> = (0..ids.len()).map(|_| Row::default()).collect();
        for seg in &self.state.segments {
            check()?;
            self.core
                .blocks
                .visit(seg, ids, lo..=hi, &mut buf, &self.core.stats, |i, c| {
                    let start = if lo <= c.first { 0 } else { c.cut(lo - 1) };
                    let end = c.cut(hi);
                    if start < end {
                        *remaining = remaining
                            .checked_sub((end - start) * 16)
                            .ok_or(super::SelectionLimit::Memory)?;
                        let span = Span {
                            column: c.clone(),
                            bounds: start..end,
                        };
                        let row = &mut rows[i];
                        if row.base.is_none() {
                            row.base = Some(span)
                        } else {
                            span.append_to(&mut row.rest)
                        }
                    }
                    Ok(())
                })?;
        }
        let mut visit = |head: &Head, bound: usize| -> Result<()> {
            if head.min > hi || head.max < lo {
                return Ok(());
            }
            for (i, (&id, row)) in ids.iter().zip(&mut rows).enumerate() {
                if i % 64 == 0 {
                    check()?;
                }
                let mut valid = true;
                let mut exceeded = false;
                let first = row.rest.len();
                head.visit(id, bound, lo, hi, |p, _| {
                    if !p.detail.is_empty() || *remaining < 16 {
                        exceeded = *remaining < 16;
                        valid = false;
                        return false;
                    }
                    *remaining -= 16;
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
