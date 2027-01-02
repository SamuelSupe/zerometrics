//! Bounded view over plain float columns for the PromQL batch evaluator.
use super::{Database, Snapshot, Stats, head::Head, segment::Buffers};
use crate::{catalog::Catalog, kernel, model::Point};
use anyhow::{Context, Result, ensure};
use smallvec::SmallVec;
use std::{
    cell::RefCell,
    cmp::Reverse,
    collections::BinaryHeap,
    ops::Range,
    sync::{Arc, OnceLock},
};

thread_local! {
    static MERGE_TIMES: RefCell<Vec<i64>> = const { RefCell::new(Vec::new()) };
    static MERGE_PACKED: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
}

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
    pub(super) fn get_point(&self, ts: i64) -> Option<Point> {
        if self.len == 0 || ts < self.first {
            return None;
        }
        let idx = if self.stride == 0 {
            self.times.binary_search(&ts).ok()?
        } else {
            let diff = ts.wrapping_sub(self.first) as u64;
            let stride = self.stride as u64;
            if !diff.is_multiple_of(stride) {
                return None;
            }
            let i = (diff / stride) as usize;
            if i >= self.len {
                return None;
            }
            i
        };
        let bits = match &self.values {
            Values::Words(w) => w[idx],
            Values::Packed(c) => c.packed().word(idx),
        };
        Some(Point {
            ts,
            bits,
            detail: Box::default(),
        })
    }
    pub(super) fn append_range_pairs(&self, lo: i64, hi: i64, out: &mut Vec<[u64; 2]>) {
        if self.len == 0 || lo > hi {
            return;
        }
        let s = if lo <= self.first {
            0
        } else {
            self.cut(lo - 1)
        };
        let e = self.cut(hi);
        if s >= e {
            return;
        }
        let bounds = s..e;
        out.reserve(bounds.len());
        match &self.values {
            Values::Words(w) => out.extend(bounds.map(|i| [self.time(i) as u64, w[i]])),
            Values::Packed(c) => {
                let first = self.time(s);
                if s == 0 {
                    out.push([first as u64, c.base]);
                }
                c.deltas(&bounds, first, self.stride).append(out);
            }
        }
    }
    fn build_from_split(times: &[i64], vals: &mut Vec<u64>) -> Option<Self> {
        let n = times.len();
        if n == 0 || vals.len() != n {
            return None;
        }
        let first = times[0];
        times[n - 1].checked_sub(first)?;
        let mut stride = if n > 1 {
            times[1].checked_sub(first)?
        } else {
            1
        };
        if stride <= 0 {
            return None;
        }
        let mut prev = first;
        for &t in &times[1..] {
            let d = t.checked_sub(prev)?;
            if d <= 0 {
                return None;
            }
            if stride != 0 && d != stride {
                stride = 0;
            }
            prev = t;
        }
        let mut col = Self::from_values(first, stride, vals, None)?;
        if stride == 0 {
            col.times = times.into();
        }
        Some(col)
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
    extra: SmallVec<[Span; 3]>,
    rest: Vec<[u64; 2]>,
    rest_runs: SmallVec<[usize; 2]>,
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

enum SortedRun<'a> {
    Regular {
        first: i64,
        stride: i64,
        vals: &'a [u64],
        pos: usize,
    },
    Irregular {
        times: &'a [i64],
        vals: &'a [u64],
        pos: usize,
    },
    Pairs {
        pairs: &'a [[u64; 2]],
        pos: usize,
    },
}
impl<'a> SortedRun<'a> {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Regular { vals, pos, .. } | Self::Irregular { vals, pos, .. } => vals.len() - pos,
            Self::Pairs { pairs, pos } => pairs.len() - pos,
        }
    }
    #[inline]
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    #[inline]
    fn first_ts(&self) -> i64 {
        match self {
            Self::Regular {
                first, stride, pos, ..
            } => *first + *stride * *pos as i64,
            Self::Irregular { times, pos, .. } => times[*pos],
            Self::Pairs { pairs, pos } => pairs[*pos][0] as i64,
        }
    }
    #[inline]
    fn last_ts(&self) -> i64 {
        match self {
            Self::Regular {
                first,
                stride,
                vals,
                ..
            } => *first + *stride * (vals.len() - 1) as i64,
            Self::Irregular { times, .. } => *times.last().unwrap(),
            Self::Pairs { pairs, .. } => pairs.last().unwrap()[0] as i64,
        }
    }
    #[inline]
    fn peek(&self) -> (i64, u64) {
        match self {
            Self::Regular {
                first,
                stride,
                vals,
                pos,
            } => (*first + *stride * *pos as i64, vals[*pos]),
            Self::Irregular { times, vals, pos } => (times[*pos], vals[*pos]),
            Self::Pairs { pairs, pos } => (pairs[*pos][0] as i64, pairs[*pos][1]),
        }
    }
    #[inline]
    fn advance(&mut self) {
        match self {
            Self::Regular { pos, .. } | Self::Irregular { pos, .. } | Self::Pairs { pos, .. } => {
                *pos += 1;
            }
        }
    }
    fn drain_pairs(&self, dst: &mut Vec<[u64; 2]>) {
        match self {
            Self::Regular {
                first,
                stride,
                vals,
                pos,
            } => dst.extend(
                vals[*pos..]
                    .iter()
                    .enumerate()
                    .map(|(o, &v)| [(*first + *stride * (*pos + o) as i64) as u64, v]),
            ),
            Self::Irregular { times, vals, pos } => dst.extend(
                times[*pos..]
                    .iter()
                    .zip(&vals[*pos..])
                    .map(|(&t, &v)| [t as u64, v]),
            ),
            Self::Pairs { pairs, pos } => dst.extend_from_slice(&pairs[*pos..]),
        }
    }
    fn drain_split(&self, times_out: &mut Vec<i64>, vals_out: &mut Vec<u64>) {
        match self {
            Self::Regular {
                first,
                stride,
                vals,
                pos,
            } => {
                let tail = &vals[*pos..];
                let mut t = *first + *stride * *pos as i64;
                let st = *stride;
                for _ in 0..tail.len() {
                    times_out.push(t);
                    t = t.wrapping_add(st);
                }
                vals_out.extend_from_slice(tail);
            }
            Self::Irregular { times, vals, pos } => {
                times_out.extend_from_slice(&times[*pos..]);
                vals_out.extend_from_slice(&vals[*pos..]);
            }
            Self::Pairs { pairs, pos } => {
                for &[t, v] in &pairs[*pos..] {
                    times_out.push(t as i64);
                    vals_out.push(v);
                }
            }
        }
    }
}

fn prepare_runs<'a>(
    spans: &'a [Span],
    rest: &'a [[u64; 2]],
    rest_runs: &[usize],
    packed_buf: &'a mut Vec<u64>,
) -> (SmallVec<[SortedRun<'a>; 6]>, usize) {
    packed_buf.clear();
    let mut packed_ranges: SmallVec<[(usize, usize); 4]> = SmallVec::new();
    for sp in spans {
        if let Values::Packed(c) = &sp.column.values {
            let start = packed_buf.len();
            if !sp.bounds.is_empty() {
                if sp.bounds.start == 0 {
                    packed_buf.push(c.base);
                }
                c.deltas(&sp.bounds, sp.time(0), sp.stride())
                    .append_values(packed_buf);
            }
            packed_ranges.push((start, packed_buf.len()));
        }
    }
    let packed_slice: &'a [u64] = &*packed_buf;
    let mut runs: SmallVec<[SortedRun<'a>; 6]> = SmallVec::new();
    let mut total = 0usize;
    let mut pi = 0usize;
    for sp in spans {
        if sp.bounds.is_empty() {
            continue;
        }
        total += sp.bounds.len();
        let vals = match &sp.column.values {
            Values::Words(w) => &w[sp.bounds.clone()],
            Values::Packed(_) => {
                let (a, b) = packed_ranges[pi];
                pi += 1;
                &packed_slice[a..b]
            }
        };
        if sp.column.stride == 0 {
            runs.push(SortedRun::Irregular {
                times: &sp.column.times[sp.bounds.clone()],
                vals,
                pos: 0,
            });
        } else {
            runs.push(SortedRun::Regular {
                first: sp.column.time(sp.bounds.start),
                stride: sp.column.stride,
                vals,
                pos: 0,
            });
        }
    }
    if !rest.is_empty() {
        let mut prev = 0usize;
        for &end in rest_runs {
            if end > prev {
                total += end - prev;
                runs.push(SortedRun::Pairs {
                    pairs: &rest[prev..end],
                    pos: 0,
                });
                prev = end;
            }
        }
        if prev < rest.len() {
            total += rest.len() - prev;
            runs.push(SortedRun::Pairs {
                pairs: &rest[prev..],
                pos: 0,
            });
        }
    }
    (runs, total)
}

fn merge_runs_into_pairs(
    mut runs: SmallVec<[SortedRun<'_>; 6]>,
    total: usize,
    dst: &mut Vec<[u64; 2]>,
) {
    dst.clear();
    if total == 0 {
        return;
    }
    dst.reserve(total);
    if runs.len() == 1 {
        runs[0].drain_pairs(dst);
        return;
    }
    runs.sort_unstable_by_key(SortedRun::first_ts);
    if runs.windows(2).all(|w| w[0].last_ts() < w[1].first_ts()) {
        for r in &runs {
            r.drain_pairs(dst);
        }
        return;
    }
    if runs.len() == 2 {
        let (left, right) = runs.split_at_mut(1);
        let (a, b) = (&mut left[0], &mut right[0]);
        while !a.is_empty() && !b.is_empty() {
            let (ta, va) = a.peek();
            let (tb, vb) = b.peek();
            if ta <= tb {
                dst.push([ta as u64, va]);
                a.advance();
            } else {
                dst.push([tb as u64, vb]);
                b.advance();
            }
        }
        if !a.is_empty() {
            a.drain_pairs(dst);
        }
        if !b.is_empty() {
            b.drain_pairs(dst);
        }
        return;
    }
    if runs.len() <= 8 {
        while runs.len() > 2 {
            let mut best_i = 0usize;
            let mut best_t = runs[0].first_ts();
            for (idx, r) in runs.iter().enumerate().skip(1) {
                let t = r.first_ts();
                if t < best_t {
                    (best_t, best_i) = (t, idx);
                }
            }
            let (t, v) = runs[best_i].peek();
            dst.push([t as u64, v]);
            runs[best_i].advance();
            if runs[best_i].is_empty() {
                runs.swap_remove(best_i);
            }
        }
        let (left, right) = runs.split_at_mut(1);
        let (a, b) = (&mut left[0], &mut right[0]);
        while !a.is_empty() && !b.is_empty() {
            let (ta, va) = a.peek();
            let (tb, vb) = b.peek();
            if ta <= tb {
                dst.push([ta as u64, va]);
                a.advance();
            } else {
                dst.push([tb as u64, vb]);
                b.advance();
            }
        }
        if !a.is_empty() {
            a.drain_pairs(dst);
        }
        if !b.is_empty() {
            b.drain_pairs(dst);
        }
        return;
    }
    let mut heap: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::with_capacity(runs.len());
    for (idx, r) in runs.iter().enumerate() {
        heap.push(Reverse((r.first_ts(), idx)));
    }
    while let Some(Reverse((_, idx))) = heap.pop() {
        let (t, v) = runs[idx].peek();
        dst.push([t as u64, v]);
        runs[idx].advance();
        if !runs[idx].is_empty() {
            heap.push(Reverse((runs[idx].first_ts(), idx)));
        }
    }
}

fn merge_runs_into_split(
    mut runs: SmallVec<[SortedRun<'_>; 6]>,
    total: usize,
    times_out: &mut Vec<i64>,
    vals_out: &mut Vec<u64>,
) -> Option<(i64, i64)> {
    times_out.clear();
    vals_out.clear();
    if total == 0 {
        return None;
    }
    vals_out.reserve(total);
    if runs.len() == 1 {
        times_out.reserve(total);
        runs[0].drain_split(times_out, vals_out);
        return None;
    }
    runs.sort_unstable_by_key(SortedRun::first_ts);
    if runs.windows(2).all(|w| w[0].last_ts() < w[1].first_ts()) {
        // Ultra-fast path: contiguous regular spans with matching stride -> zero time array writes!
        if let SortedRun::Regular { first, stride, .. } = runs[0]
            && runs
                .iter()
                .all(|r| matches!(r, SortedRun::Regular { stride: s, .. } if *s == stride))
            && runs
                .windows(2)
                .all(|w| w[0].last_ts().checked_add(stride) == Some(w[1].first_ts()))
            && runs.last().unwrap().last_ts().checked_sub(first).is_some()
        {
            for r in &runs {
                if let SortedRun::Regular { vals, pos, .. } = r {
                    vals_out.extend_from_slice(&vals[*pos..]);
                }
            }
            return Some((first, stride));
        }
        times_out.reserve(total);
        for r in &runs {
            r.drain_split(times_out, vals_out);
        }
        return None;
    }
    times_out.reserve(total);
    if runs.len() == 2 {
        let (left, right) = runs.split_at_mut(1);
        let (a, b) = (&mut left[0], &mut right[0]);
        while !a.is_empty() && !b.is_empty() {
            let (ta, va) = a.peek();
            let (tb, vb) = b.peek();
            if ta <= tb {
                times_out.push(ta);
                vals_out.push(va);
                a.advance();
            } else {
                times_out.push(tb);
                vals_out.push(vb);
                b.advance();
            }
        }
        if !a.is_empty() {
            a.drain_split(times_out, vals_out);
        }
        if !b.is_empty() {
            b.drain_split(times_out, vals_out);
        }
        return None;
    }
    if runs.len() <= 8 {
        while runs.len() > 2 {
            let mut best_i = 0usize;
            let mut best_t = runs[0].first_ts();
            for (idx, r) in runs.iter().enumerate().skip(1) {
                let t = r.first_ts();
                if t < best_t {
                    (best_t, best_i) = (t, idx);
                }
            }
            let (t, v) = runs[best_i].peek();
            times_out.push(t);
            vals_out.push(v);
            runs[best_i].advance();
            if runs[best_i].is_empty() {
                runs.swap_remove(best_i);
            }
        }
        let (left, right) = runs.split_at_mut(1);
        let (a, b) = (&mut left[0], &mut right[0]);
        while !a.is_empty() && !b.is_empty() {
            let (ta, va) = a.peek();
            let (tb, vb) = b.peek();
            if ta <= tb {
                times_out.push(ta);
                vals_out.push(va);
                a.advance();
            } else {
                times_out.push(tb);
                vals_out.push(vb);
                b.advance();
            }
        }
        if !a.is_empty() {
            a.drain_split(times_out, vals_out);
        }
        if !b.is_empty() {
            b.drain_split(times_out, vals_out);
        }
        return None;
    }
    let mut heap: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::with_capacity(runs.len());
    for (idx, r) in runs.iter().enumerate() {
        heap.push(Reverse((r.first_ts(), idx)));
    }
    while let Some(Reverse((_, idx))) = heap.pop() {
        let (t, v) = runs[idx].peek();
        times_out.push(t);
        vals_out.push(v);
        runs[idx].advance();
        if !runs[idx].is_empty() {
            heap.push(Reverse((runs[idx].first_ts(), idx)));
        }
    }
    None
}

impl Row {
    pub fn input(mut self, scratch: &mut Vec<[u64; 2]>) -> Option<WindowInput<'_>> {
        if self.extra.is_empty() && self.rest.is_empty() {
            let base = self.base?;
            scratch.clear();
            base.append_to(scratch);
            return Some(WindowInput {
                pairs: scratch,
                sealed: Some(base),
            });
        }
        if !self.rest.is_empty() && self.rest_runs.is_empty() && !kernel::ordered(&self.rest) {
            self.rest.sort_unstable_by_key(|p| p[0] as i64);
        }
        if self.base.is_none() && self.extra.is_empty() && self.rest_runs.is_empty() {
            if self.rest.is_empty() {
                return None;
            }
            *scratch = self.rest;
            return Some(WindowInput {
                pairs: scratch,
                sealed: None,
            });
        }
        let mut spans: SmallVec<[Span; 4]> = SmallVec::new();
        if let Some(b) = self.base {
            spans.push(b);
        }
        spans.extend(self.extra);
        MERGE_PACKED.with(|pcell| {
            let mut packed_buf = pcell.borrow_mut();
            let (runs, total) = prepare_runs(&spans, &self.rest, &self.rest_runs, &mut packed_buf);
            merge_runs_into_pairs(runs, total, scratch);
        });
        (!scratch.is_empty()).then_some(WindowInput {
            pairs: scratch,
            sealed: None,
        })
    }
    fn finish(mut self) -> Result<Option<Span>> {
        if self.extra.is_empty() && self.rest.is_empty() {
            return Ok(self.base);
        }
        if !self.rest.is_empty() && self.rest_runs.is_empty() && !kernel::ordered(&self.rest) {
            self.rest.sort_unstable_by_key(|p| p[0] as i64);
        }
        if self.base.is_none() && self.extra.is_empty() && self.rest_runs.is_empty() {
            if self.rest.is_empty() {
                return Ok(None);
            }
            let len = self.rest.len();
            return Ok(Some(Span {
                column: Arc::new(Column::new(&self.rest).context(Unsupported)?),
                bounds: 0..len,
            }));
        }
        let mut spans: SmallVec<[Span; 4]> = SmallVec::new();
        if let Some(b) = self.base {
            spans.push(b);
        }
        spans.extend(self.extra);
        let col = MERGE_TIMES.with(|tcell| {
            MERGE_PACKED.with(|pcell| {
                let (mut times_buf, mut packed_buf) = (tcell.borrow_mut(), pcell.borrow_mut());
                let (runs, total) =
                    prepare_runs(&spans, &self.rest, &self.rest_runs, &mut packed_buf);
                if total == 0 {
                    return Ok(None);
                }
                let mut vals = Vec::with_capacity(total);
                let col = if let Some((first, stride)) =
                    merge_runs_into_split(runs, total, &mut times_buf, &mut vals)
                {
                    Column::from_values(first, stride, &mut vals, None).context(Unsupported)?
                } else {
                    Column::build_from_split(&times_buf, &mut vals).context(Unsupported)?
                };
                Ok::<_, anyhow::Error>(Some(col))
            })
        })?;
        Ok(col.map(|c| {
            let len = c.len;
            Span {
                column: Arc::new(c),
                bounds: 0..len,
            }
        }))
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
        self.float_rows(ids, lo, hi, rem, check)?
            .into_iter()
            .map(Row::finish)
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
                            rows[i].extra.push(span);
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
                if row.rest.len() > first {
                    row.rest[first..].reverse();
                    if head.late > 0 && !kernel::ordered(&row.rest[first..]) {
                        row.rest[first..].sort_unstable_by_key(|p| p[0] as i64);
                    }
                    if first > 0 && (row.rest[first - 1][0] as i64) >= (row.rest[first][0] as i64) {
                        row.rest_runs.push(first);
                    }
                }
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
