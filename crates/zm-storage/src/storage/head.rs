//! Append-only in-memory head with sparse 2-level paged series links.
//! A snapshot only needs a high-water mark: links from newer rows always point
//! backwards, including out-of-order data. Sparse 4096-series pages avoid
//! O(max_series_id) dense allocation under high cardinality churn while
//! keeping contiguous `&mut [u32]` slices for the `head_run` zerolang kernel.
use super::journal::{le_u32, le_u64};
pub use crate::layout::{Last, Row};
use crate::model::{Point, SampleRef, SeriesId};

pub const EXTRA: u32 = 1 << 31;
pub const LATE: u32 = 1 << 30;
pub const MASK: u32 = LATE - 1;
const _: () = assert!(MASK as usize == crate::model::MAX_SERIES);
const PAGE: usize = 1 << 16;
const LINK_PAGE: usize = 4096;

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
        // Reserve only the outer page directory (~8 B per 4096 series);
        // individual 16 KiB link pages allocate lazily on first touch.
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
    fn link_page_mut(&mut self, page_idx: usize) -> &mut [u32; LINK_PAGE] {
        if page_idx >= self.links.len() {
            self.links.resize_with(page_idx + 1, || None);
        }
        let slot = &mut self.links[page_idx];
        if slot.is_none() {
            self.link_pages += 1;
            *slot = Some(Box::new([0u32; LINK_PAGE]));
        }
        slot.as_deref_mut().unwrap()
    }

    pub fn append(&mut self, id: SeriesId, p: SampleRef<'_>, late: bool) {
        let id = id as usize;
        if id + 1 > self.series_bound {
            self.series_bound = id + 1;
        }
        let page_idx = id / LINK_PAGE;
        let off = id % LINK_PAGE;
        let mut prev = self.link_page_mut(page_idx)[off];
        assert!(self.len < MASK as usize, "head row capacity exceeded");
        if late {
            self.late += 1;
            prev |= LATE;
        }
        let value = if p.detail.is_empty() {
            p.bits
        } else {
            prev |= EXTRA;
            let off_detail = self.detail.len() as u64;
            self.detail.extend_from_slice(&p.bits.to_le_bytes());
            self.detail
                .extend_from_slice(&(p.detail.len() as u32).to_le_bytes());
            self.detail.extend_from_slice(p.detail);
            off_detail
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
        self.links[page_idx].as_deref_mut().unwrap()[off] = self.len as u32;
        self.min = self.min.min(p.ts);
        self.max = self.max.max(p.ts);
    }

    /// Append one strictly fresh, plain point per consecutive id. Never
    /// publish a partially filled page to readers holding a high-water mark.
    /// Splits runs across `LINK_PAGE` boundaries so the `head_run` zerolang
    /// kernel always receives a contiguous `&mut [u32]` slice.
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
        let recent = Last {
            ts,
            ..Last::default()
        };
        let mut id = id as usize;
        assert!(self.len + words.len() <= MASK as usize);
        if id + words.len() > self.series_bound {
            self.series_bound = id + words.len();
        }
        while !words.is_empty() {
            if self.len.is_multiple_of(PAGE) {
                self.pages.push(Vec::with_capacity(PAGE));
            }
            let page_idx = id / LINK_PAGE;
            let off = id % LINK_PAGE;
            let row_avail = PAGE - self.pages.last().unwrap().len();
            let n = words.len().min(row_avail).min(LINK_PAGE - off);
            let _ = self.link_page_mut(page_idx);
            let links = &mut self.links[page_idx].as_deref_mut().unwrap()[off..off + n];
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
            // SAFETY: append_rows initializes precisely this many complete
            // rows and checks the capacity before writing.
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
            latest = tail;
            self.len += n;
            id += n;
            words = &words[n..];
        }
        self.min = self.min.min(ts);
        self.max = self.max.max(ts);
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

    /// Add every series ID that has at least one row with index `< bound` into `out`.
    pub fn extend_active_bitmap(&self, bound: usize, out: &mut roaring::RoaringBitmap) {
        if bound == 0 || self.len == 0 {
            return;
        }
        let all_visible = bound >= self.len;
        for (page_idx, slot) in self.links.iter().enumerate() {
            let Some(page) = slot.as_deref() else {
                continue;
            };
            let base = (page_idx * LINK_PAGE) as u32;
            for (off, &head_link) in page.iter().enumerate() {
                if head_link == 0 {
                    continue;
                }
                if all_visible || (head_link as usize) <= bound {
                    out.insert(base + off as u32);
                } else {
                    let mut link = head_link;
                    while link != 0 {
                        let idx = link as usize - 1;
                        if idx < bound {
                            out.insert(base + off as u32);
                            break;
                        }
                        link = self.pages[idx / PAGE][idx % PAGE].prev & MASK;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_head_pages_bound_memory_and_span_link_page_boundaries() {
        let mut head = Head::for_series(1_000_000);
        // Untouched series allocate zero link pages!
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
        // Only ONE 16 KiB link page allocated for ID 500,000 instead of 2 MiB dense array!
        assert!(head.bytes() < 32 * 1024, "bytes={}", head.bytes());
        assert_eq!(head.series_bound(), 500_001);

        // Run spanning across LINK_PAGE (4096) boundary: 4090..4110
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
