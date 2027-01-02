//! Append-only in-memory head with sparse 2-level paged series links.
use super::journal::{le_u32, le_u64};
pub use crate::layout::{Last, Row};
use crate::model::{Point, SampleRef, SeriesId};
use hashbrown::HashMap;

pub const EXTRA: u32 = 1 << 31;
pub const LATE: u32 = 1 << 30;
pub const MASK: u32 = LATE - 1;
const _: () = assert!(MASK as usize == crate::model::MAX_SERIES);
const PAGE: usize = 1 << 16;
const LINK_PAGE: usize = 4096;

pub const LAST_PAGE: usize = 4096;
pub const UNRESOLVED_FLAG: u32 = 1 << 31;
pub const PRESENT_MIN_TS_FLAG: u32 = 1 << 2;
const MAX_HOT_LAST_PAGES: usize = 256;

#[inline]
pub fn is_unresolved(last: Last) -> bool {
    last.flags == UNRESOLVED_FLAG
}
#[inline]
pub fn is_empty_last(last: Last) -> bool {
    last.ts == i64::MIN && last.flags == 0 && last.sub_ns == 0
}
#[inline]
pub fn last_from_sample(p: SampleRef<'_>) -> Last {
    let mut l = Last::from_sample(p);
    if l.ts == i64::MIN {
        l.flags |= PRESENT_MIN_TS_FLAG;
    }
    l
}
#[inline]
fn is_special(last: Last) -> bool {
    (last.flags != 0 && last.flags != UNRESOLVED_FLAG) || last.sub_ns != 0
}

#[inline]
fn update_special(
    special: &mut HashMap<SeriesId, Last>,
    id: SeriesId,
    last: Last,
    replace: bool,
) -> bool {
    if is_special(last) {
        if replace {
            special.insert(id, last);
        } else {
            special
                .entry(id)
                .and_modify(|cur| {
                    if last.ts >= cur.ts {
                        *cur = last;
                    }
                })
                .or_insert(last);
        }
        true
    } else {
        if special
            .get(&id)
            .is_some_and(|cur| !cur.is_delta() && last.ts >= cur.ts)
        {
            special.remove(&id);
        }
        false
    }
}

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct LatestSummary {
    pub series: usize,
    pub page_max_ts: Vec<i64>,
    pub special: HashMap<SeriesId, Last>,
}
impl LatestSummary {
    pub fn new(series: usize) -> Self {
        Self {
            series,
            page_max_ts: vec![i64::MIN; series.div_ceil(LAST_PAGE)],
            special: HashMap::new(),
        }
    }
    pub fn resize(&mut self, series: usize) {
        if series > self.series {
            self.series = series;
            let pages = series.div_ceil(LAST_PAGE);
            if pages > self.page_max_ts.len() {
                self.page_max_ts.resize(pages, i64::MIN);
            }
        }
    }
    #[inline]
    pub fn record(&mut self, id: SeriesId, last: Last) {
        let idx = id as usize;
        if idx >= self.series {
            self.resize(idx + 1);
        }
        let p = idx / LAST_PAGE;
        self.page_max_ts[p] = self.page_max_ts[p].max(last.ts);
        update_special(&mut self.special, id, last, false);
    }
    #[inline]
    pub fn get_persisted(&self, id: SeriesId) -> Last {
        self.special.get(&id).copied().unwrap_or_default()
    }
}

#[derive(Clone, Default)]
pub struct PagedLast {
    len: usize,
    pages: Vec<Option<Box<[Last; LAST_PAGE]>>>,
    page_max_ts: Vec<i64>,
    page_has_special: Vec<bool>,
    touch_gen: Vec<u64>,
    gen_clock: u64,
    allocated_pages: usize,
    special: HashMap<SeriesId, Last>,
}
impl PagedLast {
    pub fn from_summary(summary: &LatestSummary, series: usize) -> Self {
        let n = series.div_ceil(LAST_PAGE);
        let mut page_max_ts = vec![i64::MIN; n];
        let c = summary.page_max_ts.len().min(n);
        page_max_ts[..c].copy_from_slice(&summary.page_max_ts[..c]);
        let mut page_has_special = vec![false; n];
        for &id in summary.special.keys() {
            if let Some(f) = page_has_special.get_mut(id as usize / LAST_PAGE) {
                *f = true;
            }
        }
        Self {
            len: series,
            pages: vec![None; n],
            page_max_ts,
            page_has_special,
            touch_gen: vec![0; n],
            gen_clock: 0,
            allocated_pages: 0,
            special: summary.special.clone(),
        }
    }
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    #[inline]
    pub fn allocated_pages(&self) -> usize {
        self.allocated_pages
    }
    #[inline]
    pub fn push(&mut self) {
        let (p, off) = (self.len / LAST_PAGE, self.len % LAST_PAGE);
        self.len += 1;
        if p >= self.pages.len() {
            self.pages.push(None);
            self.page_max_ts.push(i64::MIN);
            self.page_has_special.push(false);
            self.touch_gen.push(0);
        } else if let Some(page) = self.pages[p].as_deref_mut() {
            page[off] = Last::default();
        }
    }
    #[inline]
    fn ensure_page(&mut self, p: usize) -> &mut [Last; LAST_PAGE] {
        self.gen_clock = self.gen_clock.wrapping_add(1);
        self.touch_gen[p] = self.gen_clock;
        if self.pages[p].is_none() {
            let fill = if self.page_max_ts[p] == i64::MIN && !self.page_has_special[p] {
                Last::default()
            } else {
                Last {
                    ts: i64::MIN,
                    sub_ns: 0,
                    flags: UNRESOLVED_FLAG,
                }
            };
            self.pages[p] = Some(Box::new([fill; LAST_PAGE]));
            self.allocated_pages += 1;
        }
        self.pages[p].as_deref_mut().unwrap()
    }
    #[inline]
    pub fn might_need_segment_probe(&self, id: SeriesId, ts: i64) -> bool {
        let idx = id as usize;
        if idx >= self.len {
            return false;
        }
        let (p, off) = (idx / LAST_PAGE, idx % LAST_PAGE);
        if let Some(page) = self.pages[p].as_deref()
            && !is_unresolved(page[off])
        {
            let l = page[off];
            return !is_empty_last(l) && ts <= l.ts;
        }
        ts <= self.page_max_ts[p] || self.page_has_special[p]
    }
    #[inline]
    pub fn resolve<E>(
        &mut self,
        id: SeriesId,
        incoming_ts: i64,
        incoming_is_delta: bool,
        resolve_fn: impl FnOnce(SeriesId) -> Result<Last, E>,
    ) -> Result<Last, E> {
        let (p, off) = (id as usize / LAST_PAGE, id as usize % LAST_PAGE);
        if let Some(page) = self.pages[p].as_deref()
            && !is_unresolved(page[off])
        {
            self.gen_clock = self.gen_clock.wrapping_add(1);
            self.touch_gen[p] = self.gen_clock;
            return Ok(page[off]);
        }
        if !incoming_is_delta && incoming_ts > self.page_max_ts[p] && !self.page_has_special[p] {
            return Ok(Last::default());
        }
        let resolved = match self.special.get(&id) {
            Some(&s) => s,
            None => resolve_fn(id)?,
        };
        self.ensure_page(p)[off] = resolved;
        if is_special(resolved) {
            self.page_has_special[p] = true;
            self.special.insert(id, resolved);
        }
        Ok(resolved)
    }
    #[inline]
    pub fn set(&mut self, id: SeriesId, last: Last) {
        let (p, off) = (id as usize / LAST_PAGE, id as usize % LAST_PAGE);
        self.ensure_page(p)[off] = last;
        if update_special(&mut self.special, id, last, true) {
            self.page_has_special[p] = true;
        }
    }
    #[inline]
    pub fn run_slice_mut(
        &mut self,
        id: SeriesId,
        max_len: usize,
        ts: i64,
    ) -> Option<(&mut [Last], bool)> {
        let idx = id as usize;
        if idx >= self.len {
            return None;
        }
        let (p, off) = (idx / LAST_PAGE, idx % LAST_PAGE);
        let avail = (LAST_PAGE - off).min(self.len - idx).min(max_len);
        let fresh = ts > self.page_max_ts[p] && !self.page_has_special[p];
        if avail < 16 || (self.pages[p].is_none() && !fresh) {
            return None;
        }
        Some((&mut self.ensure_page(p)[off..off + avail], fresh))
    }
    pub fn apply_recovered(&mut self, id: SeriesId, p: SampleRef<'_>, late: bool) -> bool {
        let idx = id as usize;
        if idx >= self.len {
            return false;
        }
        let (pg, off) = (idx / LAST_PAGE, idx % LAST_PAGE);
        if !late {
            let l = last_from_sample(p);
            if update_special(&mut self.special, id, l, false) {
                self.page_has_special[pg] = true;
            }
            if let Some(page) = self.pages[pg].as_deref_mut() {
                let slot = &mut page[off];
                let newer = if is_unresolved(*slot) {
                    p.ts > self.page_max_ts[pg]
                } else {
                    is_empty_last(*slot) || p.ts > slot.ts
                };
                if newer {
                    *slot = l;
                }
            }
        }
        self.page_max_ts[pg] = self.page_max_ts[pg].max(p.ts);
        true
    }
    pub fn evict_cold_pages(&mut self) {
        if self.allocated_pages <= MAX_HOT_LAST_PAGES {
            return;
        }
        let mut active: Vec<_> = self
            .pages
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().map(|_| (self.touch_gen[i], i)))
            .collect();
        active.sort_unstable_by_key(|&(g, _)| g);
        for (_, p) in active
            .into_iter()
            .take(self.allocated_pages.saturating_sub(MAX_HOT_LAST_PAGES / 2))
        {
            let Some(page) = self.pages[p].take() else {
                continue;
            };
            self.allocated_pages -= 1;
            let (base, mut max_ts) = ((p * LAST_PAGE) as u32, self.page_max_ts[p]);
            for (off, &slot) in page.iter().enumerate() {
                if is_unresolved(slot) || is_empty_last(slot) {
                    continue;
                }
                max_ts = max_ts.max(slot.ts);
                if update_special(&mut self.special, base + off as u32, slot, false) {
                    self.page_has_special[p] = true;
                }
            }
            self.page_max_ts[p] = max_ts;
        }
    }
}

#[derive(Default)]
pub struct Head {
    links: Vec<Option<Box<[u32; LINK_PAGE]>>>,
    link_pages: usize,
    series_bound: usize,
    pages: Vec<Vec<Row>>,
    detail: Vec<u8>,
    len: usize,
    pub min: i64,
    pub max: i64,
    pub late: usize,
}
impl Head {
    pub fn new() -> Self {
        Self {
            min: i64::MAX,
            max: i64::MIN,
            ..Default::default()
        }
    }
    pub fn for_series(n: usize) -> Self {
        Self {
            links: Vec::with_capacity(n.div_ceil(LINK_PAGE)),
            ..Self::new()
        }
    }
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    pub fn series_bound(&self) -> usize {
        self.series_bound
    }
    pub fn bytes(&self) -> usize {
        self.len * size_of::<Row>()
            + self.detail.len()
            + self.link_pages * LINK_PAGE * 4
            + self.links.len() * size_of::<Option<Box<[u32; LINK_PAGE]>>>()
    }
    #[inline]
    fn link_page_mut(&mut self, p: usize) -> &mut [u32; LINK_PAGE] {
        if p >= self.links.len() {
            self.links.resize_with(p + 1, || None);
        }
        self.links[p].get_or_insert_with(|| {
            self.link_pages += 1;
            Box::new([0u32; LINK_PAGE])
        })
    }
    pub fn append(&mut self, id: SeriesId, p: SampleRef<'_>, late: bool) {
        let idx = id as usize;
        self.series_bound = self.series_bound.max(idx + 1);
        let (pg, off) = (idx / LINK_PAGE, idx % LINK_PAGE);
        let mut prev = self.link_page_mut(pg)[off];
        assert!(self.len < MASK as usize, "head row capacity exceeded");
        if late {
            self.late += 1;
            prev |= LATE;
        }
        let value = if p.detail.is_empty() {
            p.bits
        } else {
            prev |= EXTRA;
            let off_d = self.detail.len() as u64;
            self.detail.extend_from_slice(&p.bits.to_le_bytes());
            self.detail
                .extend_from_slice(&(p.detail.len() as u32).to_le_bytes());
            self.detail.extend_from_slice(p.detail);
            off_d
        };
        if self.len.is_multiple_of(PAGE) {
            self.pages.push(Vec::with_capacity(PAGE));
        }
        self.pages.last_mut().unwrap().push(Row {
            ts: p.ts,
            value,
            prev,
        });
        self.len += 1;
        self.links[pg].as_deref_mut().unwrap()[off] = self.len as u32;
        (self.min, self.max) = (self.min.min(p.ts), self.max.max(p.ts));
    }
    pub fn append_run(
        &mut self,
        id: SeriesId,
        ts: i64,
        mut words: &[u64],
        mut latest: &mut [Last],
    ) {
        assert_eq!(words.len(), latest.len());
        if words.is_empty() {
            return;
        }
        let (recent, mut id) = (
            Last {
                ts,
                ..Last::default()
            },
            id as usize,
        );
        assert!(self.len + words.len() <= MASK as usize);
        self.series_bound = self.series_bound.max(id + words.len());
        while !words.is_empty() {
            if self.len.is_multiple_of(PAGE) {
                self.pages.push(Vec::with_capacity(PAGE));
            }
            let (pg, off) = (id / LINK_PAGE, id % LINK_PAGE);
            let n = words
                .len()
                .min(PAGE - self.pages.last().unwrap().len())
                .min(LINK_PAGE - off);
            let _ = self.link_page_mut(pg);
            let links = &mut self.links[pg].as_deref_mut().unwrap()[off..off + n];
            let page = self.pages.last_mut().unwrap();
            let (page_latest, tail) = latest.split_at_mut(n);
            let done = crate::kernel::write::append_rows(
                page.spare_capacity_mut(),
                links,
                page_latest,
                &words[..n],
                recent,
                self.len as u32,
            );
            // SAFETY: append_rows initializes precisely `done` rows within spare capacity.
            unsafe { page.set_len(page.len() + done) };
            for i in done..n {
                page.push(Row {
                    ts,
                    value: words[i],
                    prev: links[i],
                });
                links[i] = (self.len + i + 1) as u32;
            }
            page_latest[done..].fill(recent);
            (latest, self.len, id, words) = (tail, self.len + n, id + n, &words[n..]);
        }
        (self.min, self.max) = (self.min.min(ts), self.max.max(ts));
    }
    pub fn visit<'a>(
        &'a self,
        id: SeriesId,
        bound: usize,
        lo: i64,
        hi: i64,
        mut accept: impl FnMut(SampleRef<'a>, bool) -> bool,
    ) {
        if lo > hi || lo > self.max || hi < self.min {
            return;
        }
        let id = id as usize;
        let mut link = self
            .links
            .get(id / LINK_PAGE)
            .and_then(|p| p.as_deref())
            .map_or(0, |p| p[id % LINK_PAGE]);
        while link != 0 {
            let idx = link as usize - 1;
            let row = self.pages[idx / PAGE][idx % PAGE];
            link = row.prev & MASK;
            if idx >= bound || row.ts < lo || row.ts > hi {
                continue;
            }
            let mut p = SampleRef {
                ts: row.ts,
                bits: row.value,
                detail: &[],
            };
            if row.prev & EXTRA != 0 {
                let tail = &self.detail[row.value as usize..];
                p.bits = le_u64(tail);
                p.detail = &tail[12..12 + le_u32(&tail[8..]) as usize];
            }
            if !accept(p, row.prev & LATE != 0) {
                break;
            }
        }
    }
    pub fn collect(&self, id: SeriesId, bound: usize, lo: i64, hi: i64, out: &mut Vec<Point>) {
        let n = out.len();
        self.visit(id, bound, lo, hi, |p, _| {
            out.push(p.to_owned());
            true
        });
        out[n..].reverse();
    }
    pub fn has_point_in(&self, id: SeriesId, bound: usize, lo: i64, hi: i64) -> bool {
        let mut found = false;
        self.visit(id, bound, lo, hi, |_, _| {
            found = true;
            false
        });
        found
    }
    fn for_each_nonempty_link(&self, mut f: impl FnMut(SeriesId, u32)) {
        if self.len == 0 {
            return;
        }
        for (pg, slot) in self.links.iter().enumerate() {
            let Some(page) = slot.as_deref() else {
                continue;
            };
            let base = (pg * LINK_PAGE) as u32;
            for (off, &head_link) in page.iter().enumerate() {
                if head_link != 0 {
                    f(base + off as u32, head_link);
                }
            }
        }
    }
    pub fn active_series(&self, out: &mut Vec<SeriesId>) {
        out.clear();
        self.for_each_nonempty_link(|id, _| out.push(id));
    }
    pub fn extend_active_bitmap(&self, bound: usize, out: &mut roaring::RoaringBitmap) {
        if bound == 0 {
            return;
        }
        let all = bound >= self.len;
        self.for_each_nonempty_link(|id, mut link| {
            if all || (link as usize) <= bound {
                out.insert(id);
                return;
            }
            while link != 0 {
                let idx = link as usize - 1;
                if idx < bound {
                    out.insert(id);
                    break;
                }
                link = self.pages[idx / PAGE][idx % PAGE].prev & MASK;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_head_pages_bound_memory_and_span_link_page_boundaries() {
        let mut head = Head::for_series(1_000_000);
        assert_eq!(head.bytes(), 0);
        head.append(
            500_000,
            SampleRef {
                ts: 1000,
                bits: 42.0f64.to_bits(),
                detail: &[],
            },
            false,
        );
        assert!(head.bytes() < 32 * 1024, "bytes={}", head.bytes());
        assert_eq!(head.series_bound(), 500_001);

        let words: Vec<u64> = (0..20).map(|i| (i as f64).to_bits()).collect();
        let mut latest = vec![Last::default(); 20];
        head.append_run(4090, 2000, &words, &mut latest);
        assert!(latest.iter().all(|l| l.ts == 2000));
        let mut out = Vec::new();
        for i in 0..20u32 {
            out.clear();
            head.collect(4090 + i, head.len(), 0, 5000, &mut out);
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].ts, 2000);
            assert_eq!(out[0].bits, (i as f64).to_bits());
        }
    }

    #[test]
    fn empty_append_run_and_inverted_query_range_keep_invariants() {
        let mut head = Head::new();
        head.append_run(0, 1234, &[], &mut []);
        assert!(head.is_empty());
        assert_eq!((head.min, head.max), (i64::MAX, i64::MIN));
        head.append(0, SampleRef::float(500, 1.0), false);
        assert!(!head.has_point_in(0, head.len(), 600, 400));
        let mut out = Vec::new();
        head.collect(0, head.len(), 600, 400, &mut out);
        assert!(out.is_empty());
    }
}
