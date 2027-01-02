//! Unified per-label inverted index: read-only `mmap` base shards + zero-hydration live
//! write overlay, lazily sorted dictionary, adaptive 16-shard trigram index, and parallel SIMD scan.
use super::arena::StringPool;
use super::index::{IndexBacking, LazyShardRef, decode_shard_posting};
use super::trigram::{MmapTrigram, TRIGRAM_THRESHOLD, TrigramIndex, TrigramLookup};
use super::{Postings, ValueId};
use crate::model::SeriesId;
use anyhow::Result;
use hashbrown::{HashMap, HashTable};
use parking_lot::RwLock;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::sync::atomic::{AtomicU32, Ordering as AtomicOrd};
use std::{borrow::Cow, ops::ControlFlow, sync::Arc};

type DeltaMap = HashMap<u32, Postings, foldhash::fast::RandomState>;
fn h32(v: u32) -> u64 {
    (v as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}
fn lb(len: usize, mut lt: impl FnMut(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0, len);
    while lo < hi {
        let m = lo + (hi - lo) / 2;
        if lt(m) {
            lo = m + 1;
        } else {
            hi = m;
        }
    }
    lo
}
fn eb<'a>(ents: &[LabelValueEntry], s: u32, p: &'a StringPool) -> &'a [u8] {
    p.get_bytes(ents[s as usize].val_id)
}

pub(super) struct LabelValueEntry {
    pub(super) val_id: ValueId,
    pub(super) first: SeriesId,
    pub(super) many: Option<Box<Postings>>,
}
impl LabelValueEntry {
    pub(super) fn postings(&self) -> Cow<'_, Postings> {
        self.many
            .as_deref()
            .map_or_else(|| Cow::Owned(Postings::One(self.first)), Cow::Borrowed)
    }
}

pub(super) struct LazyMmapLabel {
    pub(super) backing: Arc<IndexBacking>,
    pub(super) total_values: usize,
    pub(super) shards: Vec<LazyShardRef>,
    pub(super) trigram_mmap: Option<MmapTrigram>,
}
impl LazyMmapLabel {
    fn locate(&self, slot: u32) -> (&LazyShardRef, usize) {
        let s = slot as usize;
        let sh = &self.shards[self.shards.partition_point(|sh| sh.base_slot <= s) - 1];
        (sh, s - sh.base_slot)
    }
    fn val_id_at(&self, slot: u32) -> ValueId {
        let (sh, l) = self.locate(slot);
        sh.val_id(self.backing.as_slice(), l)
    }
    fn find_by_bytes(&self, target: &[u8], pool: &StringPool) -> Option<(&LazyShardRef, usize)> {
        let d = self.backing.as_slice();
        let at = |s: &LazyShardRef, i| pool.get_bytes(s.val_id(d, i));
        let idx = self
            .shards
            .partition_point(|s| at(s, 0) <= target)
            .checked_sub(1)?;
        let sh = &self.shards[idx];
        let p = lb(sh.value_count, |m| at(sh, m) < target);
        (p < sh.value_count && at(sh, p) == target).then_some((sh, p))
    }
    fn prefix_slots(&self, pfx: &[u8], pool: &StringPool, out: &mut Vec<u32>) {
        if self.shards.is_empty() {
            return;
        }
        let d = self.backing.as_slice();
        let at = |s: &LazyShardRef, i| pool.get_bytes(s.val_id(d, i));
        let start = self
            .shards
            .partition_point(|s| at(s, 0) < pfx)
            .saturating_sub(1);
        for sh in &self.shards[start..] {
            for l in lb(sh.value_count, |m| at(sh, m) < pfx)..sh.value_count {
                if !at(sh, l).starts_with(pfx) {
                    return;
                }
                out.push((sh.base_slot + l) as u32);
            }
        }
    }
    fn first_slot_after(&self, after: &[u8], pool: &StringPool) -> usize {
        if self.shards.is_empty() {
            return 0;
        }
        let d = self.backing.as_slice();
        let at = |s: &LazyShardRef, i| pool.get_bytes(s.val_id(d, i));
        let idx = self
            .shards
            .partition_point(|s| at(s, s.value_count - 1) <= after);
        if idx >= self.shards.len() {
            return self.total_values;
        }
        let sh = &self.shards[idx];
        let l = lb(sh.value_count, |m| at(sh, m) <= after);
        sh.base_slot + l
    }
}

pub(super) struct LabelIndex {
    base: Option<LazyMmapLabel>,
    entries: Vec<LabelValueEntry>,
    base_deltas: DeltaMap,
    by_val: HashTable<u32>,
    sorted: RwLock<Vec<u32>>,
    trigram: RwLock<Option<TrigramIndex>>,
    regex_queries: AtomicU32,
    name_postings: Postings,
}
impl Default for LabelIndex {
    fn default() -> Self {
        Self {
            base: None,
            entries: Vec::new(),
            base_deltas: DeltaMap::default(),
            by_val: HashTable::new(),
            sorted: RwLock::new(Vec::new()),
            trigram: RwLock::new(None),
            regex_queries: AtomicU32::new(0),
            name_postings: Postings::Large(Box::new(RoaringBitmap::new())),
        }
    }
}

impl LabelIndex {
    pub(super) fn from_lazy_mmap(lazy: LazyMmapLabel, mut bmp: RoaringBitmap) -> Self {
        bmp.remove_run_compression();
        Self {
            base: Some(lazy),
            name_postings: Postings::Large(Box::new(bmp)),
            ..Self::default()
        }
    }
    fn base_len(&self) -> usize {
        self.base.as_ref().map_or(0, |b| b.total_values)
    }
    pub(super) fn len(&self) -> usize {
        self.base_len() + self.entries.len()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub(super) fn as_lazy(&self) -> Option<&LazyMmapLabel> {
        self.base.as_ref()
    }
    pub(super) fn is_pure_lazy(&self) -> bool {
        self.base.is_some() && self.entries.is_empty() && self.base_deltas.is_empty()
    }
    pub(super) fn name_postings(&self) -> &RoaringBitmap {
        match &self.name_postings {
            Postings::Large(b) => b,
            _ => unreachable!(),
        }
    }
    pub(super) fn name_postings_ref(&self) -> &Postings {
        &self.name_postings
    }

    fn base_postings(&self, slot: u32) -> Result<(ValueId, Postings)> {
        let base = self.base.as_ref().unwrap();
        let ((sh, l), d) = (base.locate(slot), base.backing.as_slice());
        let mut p = decode_shard_posting(d, sh, l)?;
        if let Some(delta) = self.base_deltas.get(&slot) {
            p = p.append_strictly_greater(delta);
        }
        Ok((sh.val_id(d, l), p))
    }

    #[inline]
    fn find_entry(&self, val_id: ValueId) -> Option<usize> {
        self.by_val
            .find(h32(val_id), |&s| self.entries[s as usize].val_id == val_id)
            .map(|&s| s as usize)
    }

    pub(super) fn push(
        &mut self,
        id: SeriesId,
        val_id: ValueId,
        new_global: bool,
        pool: &StringPool,
    ) {
        if let Postings::Large(bmp) = &mut self.name_postings
            && bmp.try_push(id).is_err()
        {
            bmp.insert(id);
        }
        if !new_global {
            if let Some(l) = self.find_entry(val_id) {
                let r = &mut self.entries[l];
                r.many
                    .get_or_insert_with(|| Box::new(Postings::One(r.first)))
                    .push(id);
                return;
            }
            if let Some(base) = &self.base
                && let Some((sh, loc)) = base.find_by_bytes(pool.get_bytes(val_id), pool)
            {
                self.base_deltas
                    .entry((sh.base_slot + loc) as u32)
                    .and_modify(|p| p.push(id))
                    .or_insert(Postings::One(id));
                return;
            }
        }
        let local = self.entries.len() as u32;
        self.entries.push(LabelValueEntry {
            val_id,
            first: id,
            many: None,
        });
        let ents = &self.entries;
        self.by_val
            .insert_unique(h32(val_id), local, |&s| h32(ents[s as usize].val_id));
    }
    #[inline]
    pub(super) fn get_by_val(
        &self,
        val_id: ValueId,
        pool: &StringPool,
    ) -> Option<Cow<'_, Postings>> {
        if let Some(l) = self.find_entry(val_id) {
            return Some(self.entries[l].postings());
        }
        let (sh, loc) = self
            .base
            .as_ref()?
            .find_by_bytes(pool.get_bytes(val_id), pool)?;
        Some(Cow::Owned(
            self.base_postings((sh.base_slot + loc) as u32).ok()?.1,
        ))
    }
    #[inline]
    pub(super) fn contains_value(&self, val_id: ValueId, pool: &StringPool) -> bool {
        if self.find_entry(val_id).is_some() {
            return true;
        }
        self.base
            .as_ref()
            .is_some_and(|b| b.find_by_bytes(pool.get_bytes(val_id), pool).is_some())
    }
    #[inline]
    pub(super) fn value_series_count(&self, val_id: ValueId, pool: &StringPool) -> usize {
        if let Some(l) = self.find_entry(val_id) {
            return self.entries[l].many.as_deref().map_or(1, Postings::len);
        }
        let Some(base) = &self.base else {
            return 0;
        };
        let Some((sh, loc)) = base.find_by_bytes(pool.get_bytes(val_id), pool) else {
            return 0;
        };
        let slot = (sh.base_slot + loc) as u32;
        sh.posting_len(base.backing.as_slice(), loc)
            + self.base_deltas.get(&slot).map_or(0, Postings::len)
    }
    pub(super) fn memory_bytes(&self, name_len: usize, pool: &StringPool) -> u64 {
        let mut total = 0u64;
        if let Some(base) = &self.base {
            let d = base.backing.as_slice();
            for sh in &base.shards {
                for l in 0..sh.value_count {
                    let vid = sh.val_id(d, l);
                    total = total.saturating_add((name_len + pool.get_bytes(vid).len()) as u64);
                }
            }
        }
        for e in &self.entries {
            total = total.saturating_add((name_len + pool.get_bytes(e.val_id).len()) as u64);
        }
        total
    }
    pub(super) fn for_each_value_count(&self, mut f: impl FnMut(ValueId, usize)) {
        if let Some(base) = &self.base {
            let d = base.backing.as_slice();
            for sh in &base.shards {
                for l in 0..sh.value_count {
                    let slot = (sh.base_slot + l) as u32;
                    let cnt =
                        sh.posting_len(d, l) + self.base_deltas.get(&slot).map_or(0, Postings::len);
                    f(sh.val_id(d, l), cnt);
                }
            }
        }
        for e in &self.entries {
            f(e.val_id, e.many.as_deref().map_or(1, Postings::len));
        }
    }
    #[inline]
    pub(super) fn slot_val_id(&self, slot: u32) -> ValueId {
        let b = self.base_len();
        if (slot as usize) < b {
            self.base.as_ref().unwrap().val_id_at(slot)
        } else {
            self.entries[slot as usize - b].val_id
        }
    }
    #[inline]
    pub(super) fn slot_val_and_postings(&self, slot: u32) -> (ValueId, Cow<'_, Postings>) {
        let b = self.base_len();
        if (slot as usize) < b {
            let (v, p) = self.base_postings(slot).expect("validated slot");
            (v, Cow::Owned(p))
        } else {
            let e = &self.entries[slot as usize - b];
            (e.val_id, e.postings())
        }
    }
    #[inline]
    pub(super) fn slot_postings(&self, slot: u32) -> Cow<'_, Postings> {
        let b = self.base_len();
        if (slot as usize) < b {
            Cow::Owned(self.base_postings(slot).expect("validated slot").1)
        } else {
            self.entries[slot as usize - b].postings()
        }
    }
    pub(super) fn is_sorted_ready(&self) -> bool {
        let (n, k) = (self.entries.len(), self.sorted.read().len());
        n <= 2_048 || k == n || (k > 0 && n - k <= 1_024)
    }
    fn ensure_sorted(&self, pool: &StringPool) {
        let (n, old) = (self.entries.len(), self.sorted.read().len());
        if n == 0 || old == n {
            return;
        }
        let cmp = |&a: &u32, &b: &u32| eb(&self.entries, a, pool).cmp(eb(&self.entries, b, pool));
        if n >= 8_192 && (old == 0 || n - old > (old / 8).max(2_048)) {
            let mut full: Vec<u32> = (0..n as u32).collect();
            full.par_sort_unstable_by(cmp);
            let mut g = self.sorted.write();
            if g.len() < n {
                *g = full;
            }
            return;
        }
        let mut g = self.sorted.write();
        let cur = g.len();
        if cur < n {
            g.extend(cur as u32..n as u32);
            g.sort_by(cmp);
        }
    }
    pub(super) fn for_each_sorted_slot<B>(
        &self,
        pool: &StringPool,
        f: impl FnMut(u32) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        self.for_each_sorted_slot_from(pool, None, f)
    }
    pub(super) fn for_each_sorted_slot_from<B>(
        &self,
        pool: &StringPool,
        after: Option<&[u8]>,
        mut f: impl FnMut(u32) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        let b = self.base_len();
        self.ensure_sorted(pool);
        let es = self.sorted.read();
        let (mut bi, mut ei) = match after {
            Some(a) => (
                self.base
                    .as_ref()
                    .map_or(0, |base| base.first_slot_after(a, pool)),
                lb(es.len(), |m| eb(&self.entries, es[m], pool) <= a),
            ),
            None => (0, 0),
        };
        while bi < b || ei < es.len() {
            let slot = if bi < b
                && (ei >= es.len()
                    || pool.get_bytes(self.base.as_ref().unwrap().val_id_at(bi as u32))
                        <= eb(&self.entries, es[ei], pool))
            {
                (bi += 1, (bi - 1) as u32).1
            } else {
                (ei += 1, (b + es[ei - 1] as usize) as u32).1
            };
            if let ControlFlow::Break(br) = f(slot)? {
                return Ok(ControlFlow::Break(br));
            }
        }
        Ok(ControlFlow::Continue(()))
    }
    pub(super) fn try_for_each_sorted_from<'a, B>(
        &'a self,
        pool: &'a StringPool,
        after: Option<&[u8]>,
        mut f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        self.for_each_sorted_slot_from(pool, after, |s| {
            let (v, p) = self.slot_val_and_postings(s);
            match p.as_ref() {
                Postings::One(first) => f(pool.get_str(v), *first, None),
                p => f(pool.get_str(v), p.first_id(), Some(p)),
            }
        })
    }
    pub(super) fn prefix_slots(&self, pool: &StringPool, pfx: &[u8], out: &mut Vec<u32>) {
        if let Some(base) = &self.base {
            base.prefix_slots(pfx, pool, out);
        }
        if self.entries.is_empty() {
            return;
        }
        let b = self.base_len() as u32;
        self.ensure_sorted(pool);
        let g = self.sorted.read();
        for &l in &g[lb(g.len(), |m| eb(&self.entries, g[m], pool) < pfx)..] {
            if !eb(&self.entries, l, pool).starts_with(pfx) {
                break;
            }
            out.push(b + l);
        }
    }
    pub(super) fn scan_slots_parallel(
        &self,
        pool: &StringPool,
        pred: impl Fn(&[u8]) -> bool + Sync,
    ) -> Vec<u32> {
        let total = self.len();
        (0..total.div_ceil(4_096))
            .into_par_iter()
            .flat_map_iter(|c| {
                let end = ((c + 1) * 4_096).min(total);
                (c * 4_096..end)
                    .filter(|&s| pred(pool.get_bytes(self.slot_val_id(s as u32))))
                    .map(|s| s as u32)
                    .collect::<Vec<_>>()
            })
            .collect()
    }
    fn ensure_trigram(&self, tail_only: bool, pool: &StringPool) {
        let b = self.base_len();
        let (base_slot, want) = if tail_only {
            (b, self.entries.len())
        } else {
            (0, self.len())
        };
        let cur = self.trigram.read().as_ref().map(TrigramIndex::indexed_len);
        if cur == Some(want) {
            return;
        }
        if cur.is_none() {
            let vid = |i: usize| {
                if tail_only {
                    self.entries[i].val_id
                } else {
                    self.slot_val_id(i as u32)
                }
            };
            let built = TrigramIndex::build_parallel(want, vid, base_slot, pool);
            let mut g = self.trigram.write();
            if g.as_ref().is_none_or(|t| t.indexed_len() < want) {
                *g = Some(built);
            }
        } else if let Some(t) = self.trigram.write().as_mut() {
            t.update_incremental(b, &self.entries, pool);
        }
    }
    pub(super) fn query_trigram(
        &self,
        pool: &StringPool,
        q: impl Fn(&dyn TrigramLookup) -> Option<RoaringBitmap>,
    ) -> Option<RoaringBitmap> {
        if let Some(mm) = self.base.as_ref().and_then(|b| b.trigram_mmap.as_ref()) {
            let (mut bmp, tail, b) = (q(mm)?, self.entries.len(), self.base_len());
            if tail > 0 && tail <= 256 {
                bmp.insert_range(b as u32..(b + tail) as u32);
            } else if tail > 256 {
                self.ensure_trigram(true, pool);
                if let Some(tb) = self.trigram.read().as_ref().and_then(|t| q(t)) {
                    bmp |= tb;
                }
            }
            return Some(bmp);
        }
        let cold = self.trigram.read().is_none()
            && self.regex_queries.fetch_add(1, AtomicOrd::Relaxed) == 0;
        if self.len() <= TRIGRAM_THRESHOLD || cold {
            return None;
        }
        self.ensure_trigram(false, pool);
        self.trigram.read().as_ref().and_then(|t| q(t))
    }
    pub(super) fn collect_value_counts<'a>(
        &'a self,
        pool: &'a StringPool,
    ) -> Vec<(&'a str, usize)> {
        let b = self.base_len();
        (0..self.len() as u32)
            .map(|s| {
                if (s as usize) < b {
                    let base = self.base.as_ref().unwrap();
                    let ((sh, l), d) = (base.locate(s), base.backing.as_slice());
                    let cnt =
                        sh.posting_len(d, l) + self.base_deltas.get(&s).map_or(0, Postings::len);
                    (pool.get_str(sh.val_id(d, l)), cnt)
                } else {
                    let e = &self.entries[s as usize - b];
                    (
                        pool.get_str(e.val_id),
                        e.many.as_deref().map_or(1, Postings::len),
                    )
                }
            })
            .collect()
    }
}
