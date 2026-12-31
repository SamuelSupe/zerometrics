//! Per-label-name inverted index backed by global `ValueId`s (zero duplicate strings),
//! per-label presence `RoaringBitmap`, lazily-maintained lexicographically sorted value
//! order for O(log V) prefix search and O(K) early-stop `limit=K` streaming, and an
//! adaptive trigram index for high-cardinality regex/substring pushdown.
use super::arena::StringPool;
use super::trigram::{TRIGRAM_THRESHOLD, TrigramIndex};
use super::{Postings, ValueId};
use crate::model::SeriesId;
use anyhow::Result;
use hashbrown::{HashTable, hash_table::Entry};
use parking_lot::RwLock;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::{borrow::Cow, cmp::Ordering, ops::ControlFlow};

#[inline(always)]
fn hash_u32(v: u32) -> u64 {
    (v as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

pub(super) struct LabelValueEntry {
    pub(super) val_id: ValueId,
    pub(super) first: SeriesId,
    /// When `None`, `first` is the entire singleton posting list.
    pub(super) many: Option<Box<Postings>>,
}

impl LabelValueEntry {
    #[inline]
    pub(super) fn postings(&self) -> Cow<'_, Postings> {
        match self.many.as_deref() {
            Some(postings) => Cow::Borrowed(postings),
            None => Cow::Owned(Postings::One(self.first)),
        }
    }

    #[inline]
    pub(super) fn posting_len(&self) -> usize {
        match self.many.as_deref() {
            Some(postings) => postings.len(),
            None => 1,
        }
    }
}

/// Lazily-maintained lexicographical ordering over `LabelIndex::entries`.
///
/// - Right after `ZMPS0002` restore, `entries[0..indexed_len]` is ALREADY strictly
///   sorted (`identity_sorted = true`), requiring ZERO extra `Vec<u32>` memory.
/// - Small incremental appends (`tail_slots`) are sorted independently and merged
///   on the fly in O(1) extra space without re-sorting millions of base entries.
/// - Large unsorted ingestion batches trigger a single Rayon parallel sort on first
///   sorted/prefix read (or checkpoint), amortized across all subsequent reads.
#[derive(Default)]
struct SortedOrder {
    slots: Vec<u32>,
    indexed_len: usize,
    identity_sorted: bool,
    tail_slots: Vec<u32>,
    tail_end: usize,
}

impl SortedOrder {
    fn identity(len: usize) -> Self {
        Self {
            slots: Vec::new(),
            indexed_len: len,
            identity_sorted: true,
            tail_slots: Vec::new(),
            tail_end: len,
        }
    }

    #[inline]
    fn base_slot(&self, pos: usize) -> u32 {
        if self.identity_sorted {
            pos as u32
        } else {
            self.slots[pos]
        }
    }

    #[inline]
    fn is_up_to_date(&self, total_len: usize) -> bool {
        self.tail_end == total_len
    }

    fn build_full(entries: &[LabelValueEntry], pool: &StringPool) -> Self {
        let total = entries.len();
        let already_sorted = total <= 1
            || entries
                .windows(2)
                .all(|w| pool.get_bytes(w[0].val_id) < pool.get_bytes(w[1].val_id));
        if already_sorted {
            return Self::identity(total);
        }
        let mut slots: Vec<u32> = (0..total as u32).collect();
        if total >= 8_192 {
            slots.par_sort_unstable_by(|&a, &b| {
                pool.get_bytes(entries[a as usize].val_id)
                    .cmp(pool.get_bytes(entries[b as usize].val_id))
            });
        } else {
            slots.sort_unstable_by(|&a, &b| {
                pool.get_bytes(entries[a as usize].val_id)
                    .cmp(pool.get_bytes(entries[b as usize].val_id))
            });
        }
        Self {
            slots,
            indexed_len: total,
            identity_sorted: false,
            tail_slots: Vec::new(),
            tail_end: total,
        }
    }

    fn update_tail_sequential(&mut self, entries: &[LabelValueEntry], pool: &StringPool) {
        let total = entries.len();
        if self.tail_end >= total {
            return;
        }
        self.tail_slots
            .extend((self.tail_end as u32)..(total as u32));
        self.tail_slots.sort_unstable_by(|&a, &b| {
            pool.get_bytes(entries[a as usize].val_id)
                .cmp(pool.get_bytes(entries[b as usize].val_id))
        });
        self.tail_end = total;
    }
}

pub(super) struct LabelIndex {
    entries: Vec<LabelValueEntry>,
    by_val: HashTable<u32>,
    /// Stored as `Postings::Large(Box<RoaringBitmap>)` so callers can borrow either
    /// `&RoaringBitmap` or zero-copy `Cow::Borrowed(&Postings)` directly.
    name_postings: Postings,
    sorted: RwLock<SortedOrder>,
    trigram: RwLock<Option<TrigramIndex>>,
}

impl Default for LabelIndex {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            by_val: HashTable::new(),
            name_postings: Postings::Large(Box::new(RoaringBitmap::new())),
            sorted: RwLock::new(SortedOrder::default()),
            trigram: RwLock::new(None),
        }
    }
}

impl LabelIndex {
    pub(super) fn from_restored_sorted(
        entries: Vec<LabelValueEntry>,
        by_val: HashTable<u32>,
        name_postings: RoaringBitmap,
    ) -> Self {
        let len = entries.len();
        Self {
            entries,
            by_val,
            name_postings: Postings::Large(Box::new(name_postings)),
            sorted: RwLock::new(SortedOrder::identity(len)),
            trigram: RwLock::new(None),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub(super) fn entries(&self) -> &[LabelValueEntry] {
        &self.entries
    }

    #[inline]
    pub(super) fn name_postings(&self) -> &RoaringBitmap {
        match &self.name_postings {
            Postings::Large(b) => b,
            _ => unreachable!("name_postings is always Postings::Large"),
        }
    }

    #[inline]
    pub(super) fn name_postings_ref(&self) -> &Postings {
        &self.name_postings
    }

    #[inline]
    pub(super) fn push(&mut self, id: SeriesId, val_id: ValueId, val_is_new_global: bool) {
        if let Postings::Large(bmp) = &mut self.name_postings
            && bmp.try_push(id).is_err()
        {
            bmp.insert(id);
        }
        let h = hash_u32(val_id);
        let entries = &self.entries;
        if val_is_new_global {
            let slot = self.entries.len() as u32;
            self.entries.push(LabelValueEntry {
                val_id,
                first: id,
                many: None,
            });
            let entries = &self.entries;
            self.by_val
                .insert_unique(h, slot, |&s| hash_u32(entries[s as usize].val_id));
            return;
        }
        match self.by_val.entry(
            h,
            |&slot| entries[slot as usize].val_id == val_id,
            |&slot| hash_u32(entries[slot as usize].val_id),
        ) {
            Entry::Occupied(entry) => {
                let slot = *entry.get() as usize;
                let r = &mut self.entries[slot];
                r.many
                    .get_or_insert_with(|| Box::new(Postings::One(r.first)))
                    .push(id);
            }
            Entry::Vacant(entry) => {
                let slot = self.entries.len() as u32;
                self.entries.push(LabelValueEntry {
                    val_id,
                    first: id,
                    many: None,
                });
                entry.insert(slot);
            }
        }
    }

    #[inline]
    pub(super) fn slot_of(&self, val_id: ValueId) -> Option<u32> {
        let h = hash_u32(val_id);
        let entries = &self.entries;
        self.by_val
            .find(h, |&slot| entries[slot as usize].val_id == val_id)
            .copied()
    }

    #[inline]
    pub(super) fn get_by_val(&self, val_id: ValueId) -> Option<Cow<'_, Postings>> {
        self.slot_of(val_id)
            .map(|slot| self.entries[slot as usize].postings())
    }

    #[inline]
    pub(super) fn entry(&self, slot: u32) -> &LabelValueEntry {
        &self.entries[slot as usize]
    }

    /// True if sorted iteration can run immediately without a costly parallel re-sort
    /// (safe for non-blocking inline async handlers).
    #[inline]
    pub(super) fn is_sorted_ready(&self) -> bool {
        let total = self.entries.len();
        if total <= 2_048 {
            return true;
        }
        let guard = self.sorted.read();
        guard.is_up_to_date(total) || (guard.indexed_len > 0 && total - guard.indexed_len <= 1_024)
    }

    fn ensure_sorted(&self, pool: &StringPool) {
        let total = self.entries.len();
        let need_full_rebuild = {
            let guard = self.sorted.read();
            if guard.is_up_to_date(total) {
                return;
            }
            let unsorted_since_base = total - guard.indexed_len;
            let rebuild_threshold = (guard.indexed_len / 16).max(4_096);
            guard.indexed_len == 0 || unsorted_since_base > rebuild_threshold
        };
        if need_full_rebuild {
            // Run any parallel Rayon sort completely outside the write lock to prevent
            // work-stealing self-deadlock on non-reentrant `RwLock::write`.
            let built = SortedOrder::build_full(&self.entries, pool);
            let mut guard = self.sorted.write();
            if !guard.is_up_to_date(total) {
                *guard = built;
            }
        } else {
            // Strictly sequential small-tail update (no Rayon work under lock).
            let mut guard = self.sorted.write();
            if !guard.is_up_to_date(total) {
                guard.update_tail_sequential(&self.entries, pool);
            }
        }
    }

    /// Stream `(val_str, first_id, many_postings)` in strictly ascending lexicographical order
    /// with instant `ControlFlow::Break` early termination (`O(K)` for `limit=K`).
    pub(super) fn try_for_each_sorted<'a, B>(
        &'a self,
        pool: &'a StringPool,
        mut f: impl FnMut(&'a str, SeriesId, Option<&'a Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        if self.entries.is_empty() {
            return Ok(ControlFlow::Continue(()));
        }
        self.ensure_sorted(pool);
        let guard = self.sorted.read();
        let base_len = guard.indexed_len;
        let tail = &guard.tail_slots;
        if tail.is_empty() {
            if guard.identity_sorted {
                for e in &self.entries[..base_len] {
                    if let ControlFlow::Break(b) =
                        f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                    {
                        return Ok(ControlFlow::Break(b));
                    }
                }
            } else {
                for &slot in &guard.slots {
                    let e = &self.entries[slot as usize];
                    if let ControlFlow::Break(b) =
                        f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                    {
                        return Ok(ControlFlow::Break(b));
                    }
                }
            }
            return Ok(ControlFlow::Continue(()));
        }
        // 2-way merge of base sorted slice and small sorted tail.
        let mut bi = 0usize;
        let mut ti = 0usize;
        while bi < base_len && ti < tail.len() {
            let bslot = guard.base_slot(bi);
            let tslot = tail[ti];
            let be = &self.entries[bslot as usize];
            let te = &self.entries[tslot as usize];
            let bs = pool.get_str(be.val_id);
            let ts = pool.get_str(te.val_id);
            let (s, e) = match bs.as_bytes().cmp(ts.as_bytes()) {
                Ordering::Less => {
                    bi += 1;
                    (bs, be)
                }
                Ordering::Greater => {
                    ti += 1;
                    (ts, te)
                }
                Ordering::Equal => {
                    // Distinct `val_id`s are never equal, defensive tie-break.
                    bi += 1;
                    (bs, be)
                }
            };
            if let ControlFlow::Break(b) = f(s, e.first, e.many.as_deref())? {
                return Ok(ControlFlow::Break(b));
            }
        }
        while bi < base_len {
            let e = &self.entries[guard.base_slot(bi) as usize];
            bi += 1;
            if let ControlFlow::Break(b) = f(pool.get_str(e.val_id), e.first, e.many.as_deref())? {
                return Ok(ControlFlow::Break(b));
            }
        }
        while ti < tail.len() {
            let e = &self.entries[tail[ti] as usize];
            ti += 1;
            if let ControlFlow::Break(b) = f(pool.get_str(e.val_id), e.first, e.many.as_deref())? {
                return Ok(ControlFlow::Break(b));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Collect all `slot`s in `self.entries` in strictly ascending lex order (used by `index_image`).
    pub(super) fn sorted_slots_snapshot(&self, pool: &StringPool) -> Vec<u32> {
        let total = self.entries.len();
        if total == 0 {
            return Vec::new();
        }
        self.ensure_sorted(pool);
        let guard = self.sorted.read();
        let base_len = guard.indexed_len;
        let tail = &guard.tail_slots;
        if tail.is_empty() {
            return if guard.identity_sorted {
                (0..base_len as u32).collect()
            } else {
                guard.slots.clone()
            };
        }
        let mut out = Vec::with_capacity(total);
        let mut bi = 0usize;
        let mut ti = 0usize;
        while bi < base_len && ti < tail.len() {
            let bs = guard.base_slot(bi);
            let ts = tail[ti];
            if pool.get_bytes(self.entries[bs as usize].val_id)
                <= pool.get_bytes(self.entries[ts as usize].val_id)
            {
                out.push(bs);
                bi += 1;
            } else {
                out.push(ts);
                ti += 1;
            }
        }
        while bi < base_len {
            out.push(guard.base_slot(bi));
            bi += 1;
        }
        out.extend_from_slice(&tail[ti..]);
        out
    }

    /// O(log V + matches) prefix search over the sorted dictionary. Appends matching `slot`s
    /// into `out`.
    pub(super) fn prefix_slots(&self, pool: &StringPool, prefix: &[u8], out: &mut Vec<u32>) {
        if self.entries.is_empty() {
            return;
        }
        self.ensure_sorted(pool);
        let guard = self.sorted.read();
        let base_len = guard.indexed_len;
        // Binary search lower bound in base.
        let mut lo = 0usize;
        let mut hi = base_len;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let slot = guard.base_slot(mid);
            if pool.get_bytes(self.entries[slot as usize].val_id) < prefix {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        for pos in lo..base_len {
            let slot = guard.base_slot(pos);
            if pool
                .get_bytes(self.entries[slot as usize].val_id)
                .starts_with(prefix)
            {
                out.push(slot);
            } else {
                break;
            }
        }
        // Binary search lower bound in small sorted tail if present.
        if !guard.tail_slots.is_empty() {
            let start = guard.tail_slots.partition_point(|&slot| {
                pool.get_bytes(self.entries[slot as usize].val_id) < prefix
            });
            for &slot in &guard.tail_slots[start..] {
                if pool
                    .get_bytes(self.entries[slot as usize].val_id)
                    .starts_with(prefix)
                {
                    out.push(slot);
                } else {
                    break;
                }
            }
        }
    }

    fn ensure_trigram(&self, pool: &StringPool) -> bool {
        let len = self.entries.len();
        if len <= TRIGRAM_THRESHOLD {
            return false;
        }
        let need_full_build = {
            let guard = self.trigram.read();
            match guard.as_ref() {
                Some(t) if t.indexed_len() == len => return true,
                Some(_) => false,
                None => true,
            }
        };
        if need_full_build {
            // Build outside the write lock so Rayon work-stealing can never deadlock.
            let built = TrigramIndex::build_parallel(&self.entries, pool);
            let mut guard = self.trigram.write();
            if guard.as_ref().is_none_or(|t| t.indexed_len() < len) {
                *guard = Some(built);
            }
        } else {
            // Strictly sequential incremental catch-up (no Rayon work under lock).
            let mut guard = self.trigram.write();
            if let Some(t) = guard.as_mut() {
                t.update_incremental(&self.entries, pool);
            }
        }
        true
    }

    pub(super) fn trigram_literal(&self, pool: &StringPool, lit: &[u8]) -> Option<RoaringBitmap> {
        if lit.len() < 3 || !self.ensure_trigram(pool) {
            return None;
        }
        self.trigram
            .read()
            .as_ref()
            .and_then(|t| t.query_literal(lit))
    }

    pub(super) fn trigram_required(
        &self,
        pool: &StringPool,
        lits: &[String],
    ) -> Option<RoaringBitmap> {
        if !lits.iter().any(|s| s.len() >= 3) || !self.ensure_trigram(pool) {
            return None;
        }
        self.trigram
            .read()
            .as_ref()
            .and_then(|t| t.query_required(lits))
    }

    pub(super) fn trigram_any_of(
        &self,
        pool: &StringPool,
        lits: &[String],
    ) -> Option<RoaringBitmap> {
        if lits.is_empty() || lits.iter().any(|s| s.len() < 3) || !self.ensure_trigram(pool) {
            return None;
        }
        self.trigram
            .read()
            .as_ref()
            .and_then(|t| t.query_any_of(lits))
    }

    pub(super) fn iter<'a>(
        &'a self,
        pool: &'a StringPool,
    ) -> impl Iterator<Item = (&'a str, Cow<'a, Postings>)> {
        self.entries
            .iter()
            .map(move |e| (pool.get_str(e.val_id), e.postings()))
    }

    pub(super) fn iter_raw<'a>(
        &'a self,
        pool: &'a StringPool,
    ) -> impl Iterator<Item = (&'a str, SeriesId, Option<&'a Postings>)> {
        self.entries
            .iter()
            .map(move |e| (pool.get_str(e.val_id), e.first, e.many.as_deref()))
    }

    pub(super) fn iter_postings_raw(&self) -> impl Iterator<Item = (SeriesId, Option<&Postings>)> {
        self.entries.iter().map(|e| (e.first, e.many.as_deref()))
    }
}
