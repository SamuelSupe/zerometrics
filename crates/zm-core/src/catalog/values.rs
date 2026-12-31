//! Per-label-name inverted index backed by global `ValueId`s (zero duplicate strings),
//! uncompressed per-label presence `RoaringBitmap` (avoiding `IntervalStore` bit-by-bit
//! disjointness scans), lazily-maintained sorted value order, zero-startup-decode lazy
//! `mmap` posting shards, and persisted/in-memory adaptive trigram indexes.
use super::arena::StringPool;
use super::index::{IndexBacking, LazyShardRef, decode_shard_entry, decode_shard_posting};
use super::trigram::{MmapTrigram, TRIGRAM_THRESHOLD, TrigramIndex};
use super::{Postings, ValueId};
use crate::model::SeriesId;
use anyhow::Result;
use hashbrown::{HashTable, hash_table::Entry};
use parking_lot::RwLock;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::{borrow::Cow, cmp::Ordering, ops::ControlFlow, sync::Arc};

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

/// Lazily-maintained lexicographical ordering over `LabelStorage::Mem::entries`.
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

/// Zero-startup-decode lazy `mmap` posting shards for a high-cardinality label.
/// Shards are strictly sorted by ascending lex order of `pool.get_bytes(val_id)`.
pub(super) struct LazyMmapLabel {
    pub(super) backing: Arc<IndexBacking>,
    pub(super) total_values: usize,
    pub(super) shards: Vec<LazyShardRef>,
    pub(super) trigram_mmap: Option<MmapTrigram>,
}

impl LazyMmapLabel {
    #[inline]
    fn locate_global_slot(&self, slot: u32) -> Option<(&LazyShardRef, usize)> {
        let s = slot as usize;
        if s >= self.total_values || self.shards.is_empty() {
            return None;
        }
        let idx = self
            .shards
            .partition_point(|sh| sh.base_slot <= s)
            .checked_sub(1)?;
        let sh = &self.shards[idx];
        let local = s - sh.base_slot;
        (local < sh.value_count).then_some((sh, local))
    }

    /// O(log V) binary search directly inside `mmap` shards for `target_bytes`.
    fn find_by_bytes(&self, target: &[u8], pool: &StringPool) -> Option<(&LazyShardRef, usize)> {
        if self.shards.is_empty() {
            return None;
        }
        let data = self.backing.as_slice();
        let shard_idx = self
            .shards
            .partition_point(|sh| pool.get_bytes(sh.val_id(data, 0)) <= target)
            .checked_sub(1)?;
        let sh = &self.shards[shard_idx];
        let mut lo = 0usize;
        let mut hi = sh.value_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match pool.get_bytes(sh.val_id(data, mid)).cmp(target) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Some((sh, mid)),
            }
        }
        None
    }

    /// O(log V + matches) prefix scan directly inside `mmap` shards.
    fn collect_prefix_slots(&self, prefix: &[u8], pool: &StringPool, out: &mut Vec<u32>) {
        if self.shards.is_empty() {
            return;
        }
        let data = self.backing.as_slice();
        // Find first shard that could contain strings >= prefix.
        let mut shard_idx = self
            .shards
            .partition_point(|sh| pool.get_bytes(sh.val_id(data, 0)) < prefix)
            .saturating_sub(1);
        while shard_idx < self.shards.len() {
            let sh = &self.shards[shard_idx];
            let mut lo = 0usize;
            let mut hi = sh.value_count;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if pool.get_bytes(sh.val_id(data, mid)) < prefix {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            for local in lo..sh.value_count {
                let vid = sh.val_id(data, local);
                if pool.get_bytes(vid).starts_with(prefix) {
                    out.push((sh.base_slot + local) as u32);
                } else {
                    return;
                }
            }
            shard_idx += 1;
        }
    }

    fn hydrate_entries(&self) -> Vec<LabelValueEntry> {
        let data = self.backing.as_slice();
        let decode_one = |sh: &LazyShardRef| -> Vec<LabelValueEntry> {
            let mut out = Vec::with_capacity(sh.value_count);
            for local in 0..sh.value_count {
                let vid = sh.val_id(data, local);
                let (first, many) =
                    decode_shard_entry(data, sh, local).expect("validated mmap shard entry");
                out.push(LabelValueEntry {
                    val_id: vid,
                    first,
                    many: many.map(Box::new),
                });
            }
            out
        };
        if self.shards.len() >= 2 && self.total_values >= 4_096 {
            let parts: Vec<Vec<LabelValueEntry>> = self.shards.par_iter().map(decode_one).collect();
            let mut all = Vec::with_capacity(self.total_values);
            for part in parts {
                all.extend(part);
            }
            all
        } else {
            let mut all = Vec::with_capacity(self.total_values);
            for sh in &self.shards {
                all.extend(decode_one(sh));
            }
            all
        }
    }
}

enum LabelStorage {
    Mem {
        entries: Vec<LabelValueEntry>,
        by_val: HashTable<u32>,
        sorted: RwLock<SortedOrder>,
        trigram: RwLock<Option<TrigramIndex>>,
        trigram_mmap: Option<MmapTrigram>,
    },
    Lazy(LazyMmapLabel),
}

pub(super) struct LabelIndex {
    storage: LabelStorage,
    /// Stored as uncompressed `Postings::Large(Box<RoaringBitmap>)` (NEVER run-compressed
    /// in RAM!) so `is_disjoint` uses fast word-level SIMD bitmap operations rather than
    /// `roaring::IntervalStore`'s bit-by-bit scan.
    name_postings: Postings,
}

impl Default for LabelIndex {
    fn default() -> Self {
        Self {
            storage: LabelStorage::Mem {
                entries: Vec::new(),
                by_val: HashTable::new(),
                sorted: RwLock::new(SortedOrder::default()),
                trigram: RwLock::new(None),
                trigram_mmap: None,
            },
            name_postings: Postings::Large(Box::new(RoaringBitmap::new())),
        }
    }
}

impl LabelIndex {
    pub(super) fn from_restored_sorted(
        entries: Vec<LabelValueEntry>,
        by_val: HashTable<u32>,
        mut name_postings: RoaringBitmap,
        trigram_mmap: Option<MmapTrigram>,
    ) -> Self {
        name_postings.remove_run_compression();
        let len = entries.len();
        Self {
            storage: LabelStorage::Mem {
                entries,
                by_val,
                sorted: RwLock::new(SortedOrder::identity(len)),
                trigram: RwLock::new(None),
                trigram_mmap,
            },
            name_postings: Postings::Large(Box::new(name_postings)),
        }
    }

    pub(super) fn from_lazy_mmap(lazy: LazyMmapLabel, mut name_postings: RoaringBitmap) -> Self {
        name_postings.remove_run_compression();
        Self {
            storage: LabelStorage::Lazy(lazy),
            name_postings: Postings::Large(Box::new(name_postings)),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => entries.len(),
            LabelStorage::Lazy(lazy) => lazy.total_values,
        }
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(super) fn as_lazy(&self) -> Option<&LazyMmapLabel> {
        match &self.storage {
            LabelStorage::Lazy(lazy) => Some(lazy),
            LabelStorage::Mem { .. } => None,
        }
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

    /// Hydrate a lazy `mmap` label into mutable `Mem` storage (only needed when new live
    /// writes or WAL-tail recovery touch this label after restart).
    fn ensure_mut_mem(&mut self) {
        if matches!(self.storage, LabelStorage::Mem { .. }) {
            return;
        }
        let LabelStorage::Lazy(lazy) = std::mem::replace(
            &mut self.storage,
            LabelStorage::Mem {
                entries: Vec::new(),
                by_val: HashTable::new(),
                sorted: RwLock::new(SortedOrder::default()),
                trigram: RwLock::new(None),
                trigram_mmap: None,
            },
        ) else {
            unreachable!();
        };
        let entries = lazy.hydrate_entries();
        let mut by_val = HashTable::with_capacity(entries.len());
        for (slot, e) in entries.iter().enumerate() {
            let h = hash_u32(e.val_id);
            by_val.insert_unique(h, slot as u32, |&s| hash_u32(entries[s as usize].val_id));
        }
        let len = entries.len();
        self.storage = LabelStorage::Mem {
            entries,
            by_val,
            sorted: RwLock::new(SortedOrder::identity(len)),
            trigram: RwLock::new(None),
            trigram_mmap: lazy.trigram_mmap,
        };
    }

    #[inline]
    pub(super) fn push(&mut self, id: SeriesId, val_id: ValueId, val_is_new_global: bool) {
        self.ensure_mut_mem();
        if let Postings::Large(bmp) = &mut self.name_postings
            && bmp.try_push(id).is_err()
        {
            bmp.insert(id);
        }
        let LabelStorage::Mem {
            entries, by_val, ..
        } = &mut self.storage
        else {
            unreachable!();
        };
        let h = hash_u32(val_id);
        if val_is_new_global {
            let slot = entries.len() as u32;
            entries.push(LabelValueEntry {
                val_id,
                first: id,
                many: None,
            });
            let entries_ref = &*entries;
            by_val.insert_unique(h, slot, |&s| hash_u32(entries_ref[s as usize].val_id));
            return;
        }
        match by_val.entry(
            h,
            |&slot| entries[slot as usize].val_id == val_id,
            |&slot| hash_u32(entries[slot as usize].val_id),
        ) {
            Entry::Occupied(entry) => {
                let slot = *entry.get() as usize;
                let r = &mut entries[slot];
                r.many
                    .get_or_insert_with(|| Box::new(Postings::One(r.first)))
                    .push(id);
            }
            Entry::Vacant(entry) => {
                let slot = entries.len() as u32;
                entries.push(LabelValueEntry {
                    val_id,
                    first: id,
                    many: None,
                });
                entry.insert(slot);
            }
        }
    }

    #[inline]
    pub(super) fn slot_of(&self, val_id: ValueId, pool: &StringPool) -> Option<u32> {
        match &self.storage {
            LabelStorage::Mem {
                entries, by_val, ..
            } => {
                let h = hash_u32(val_id);
                by_val
                    .find(h, |&slot| entries[slot as usize].val_id == val_id)
                    .copied()
            }
            LabelStorage::Lazy(lazy) => {
                let (sh, local) = lazy.find_by_bytes(pool.get_bytes(val_id), pool)?;
                Some((sh.base_slot + local) as u32)
            }
        }
    }

    #[inline]
    pub(super) fn get_by_val(
        &self,
        val_id: ValueId,
        pool: &StringPool,
    ) -> Option<Cow<'_, Postings>> {
        match &self.storage {
            LabelStorage::Mem {
                entries, by_val, ..
            } => {
                let h = hash_u32(val_id);
                by_val
                    .find(h, |&slot| entries[slot as usize].val_id == val_id)
                    .map(|&slot| entries[slot as usize].postings())
            }
            LabelStorage::Lazy(lazy) => {
                let (sh, local) = lazy.find_by_bytes(pool.get_bytes(val_id), pool)?;
                let p = decode_shard_posting(lazy.backing.as_slice(), sh, local).ok()?;
                Some(Cow::Owned(p))
            }
        }
    }

    /// Return `(val_id, Cow<Postings>)` for a local `slot` (works for both `Mem` and `Lazy`).
    #[inline]
    pub(super) fn slot_val_and_postings(&self, slot: u32) -> (ValueId, Cow<'_, Postings>) {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => {
                let e = &entries[slot as usize];
                (e.val_id, e.postings())
            }
            LabelStorage::Lazy(lazy) => {
                let (sh, local) = lazy.locate_global_slot(slot).expect("valid lazy slot");
                let data = lazy.backing.as_slice();
                let vid = sh.val_id(data, local);
                let p =
                    decode_shard_posting(data, sh, local).expect("validated lazy shard posting");
                (vid, Cow::Owned(p))
            }
        }
    }

    /// Fast O(1) `val_id` lookup for `slot` without decoding its posting list yet.
    #[inline]
    pub(super) fn slot_val_id(&self, slot: u32) -> ValueId {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => entries[slot as usize].val_id,
            LabelStorage::Lazy(lazy) => {
                let (sh, local) = lazy.locate_global_slot(slot).expect("valid lazy slot");
                sh.val_id(lazy.backing.as_slice(), local)
            }
        }
    }

    /// True if sorted iteration can run immediately without a blocking re-sort.
    #[inline]
    pub(super) fn is_sorted_ready(&self) -> bool {
        match &self.storage {
            LabelStorage::Lazy(_) => true,
            LabelStorage::Mem {
                entries, sorted, ..
            } => {
                let total = entries.len();
                if total <= 2_048 {
                    return true;
                }
                let guard = sorted.read();
                guard.is_up_to_date(total)
                    || (guard.indexed_len > 0 && total - guard.indexed_len <= 1_024)
            }
        }
    }

    fn ensure_sorted_mem(
        entries: &[LabelValueEntry],
        sorted: &RwLock<SortedOrder>,
        pool: &StringPool,
    ) {
        let total = entries.len();
        let need_full_rebuild = {
            let guard = sorted.read();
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
            let built = SortedOrder::build_full(entries, pool);
            let mut guard = sorted.write();
            if !guard.is_up_to_date(total) {
                *guard = built;
            }
        } else {
            // Strictly sequential small-tail update (no Rayon work under lock).
            let mut guard = sorted.write();
            if !guard.is_up_to_date(total) {
                guard.update_tail_sequential(entries, pool);
            }
        }
    }

    /// Stream `(val_str, first_id, many_postings)` in strictly ascending lexicographical order
    /// with instant `ControlFlow::Break` early termination (`O(K)` for `limit=K`).
    pub(super) fn try_for_each_sorted<'a, B>(
        &'a self,
        pool: &'a StringPool,
        mut f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        match &self.storage {
            LabelStorage::Lazy(lazy) => {
                let data = lazy.backing.as_slice();
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        let vid = sh.val_id(data, local);
                        let (first, many) = decode_shard_entry(data, sh, local)?;
                        if let ControlFlow::Break(b) = f(pool.get_str(vid), first, many.as_ref())? {
                            return Ok(ControlFlow::Break(b));
                        }
                    }
                }
                Ok(ControlFlow::Continue(()))
            }
            LabelStorage::Mem {
                entries, sorted, ..
            } => {
                if entries.is_empty() {
                    return Ok(ControlFlow::Continue(()));
                }
                Self::ensure_sorted_mem(entries, sorted, pool);
                let guard = sorted.read();
                let base_len = guard.indexed_len;
                let tail = &guard.tail_slots;
                if tail.is_empty() {
                    if guard.identity_sorted {
                        for e in &entries[..base_len] {
                            if let ControlFlow::Break(b) =
                                f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                            {
                                return Ok(ControlFlow::Break(b));
                            }
                        }
                    } else {
                        for &slot in &guard.slots {
                            let e = &entries[slot as usize];
                            if let ControlFlow::Break(b) =
                                f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                            {
                                return Ok(ControlFlow::Break(b));
                            }
                        }
                    }
                    return Ok(ControlFlow::Continue(()));
                }
                let mut bi = 0usize;
                let mut ti = 0usize;
                while bi < base_len && ti < tail.len() {
                    let bslot = guard.base_slot(bi);
                    let tslot = tail[ti];
                    let be = &entries[bslot as usize];
                    let te = &entries[tslot as usize];
                    let bs = pool.get_str(be.val_id);
                    let ts = pool.get_str(te.val_id);
                    let (s, e) = match bs.as_bytes().cmp(ts.as_bytes()) {
                        Ordering::Less | Ordering::Equal => {
                            bi += 1;
                            (bs, be)
                        }
                        Ordering::Greater => {
                            ti += 1;
                            (ts, te)
                        }
                    };
                    if let ControlFlow::Break(b) = f(s, e.first, e.many.as_deref())? {
                        return Ok(ControlFlow::Break(b));
                    }
                }
                while bi < base_len {
                    let e = &entries[guard.base_slot(bi) as usize];
                    bi += 1;
                    if let ControlFlow::Break(b) =
                        f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                    {
                        return Ok(ControlFlow::Break(b));
                    }
                }
                while ti < tail.len() {
                    let e = &entries[tail[ti] as usize];
                    ti += 1;
                    if let ControlFlow::Break(b) =
                        f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                    {
                        return Ok(ControlFlow::Break(b));
                    }
                }
                Ok(ControlFlow::Continue(()))
            }
        }
    }

    /// Collect all `slot`s in strictly ascending lex order (used by `index_image` on `Mem` labels).
    pub(super) fn sorted_slots_snapshot(&self, pool: &StringPool) -> Vec<u32> {
        let LabelStorage::Mem {
            entries, sorted, ..
        } = &self.storage
        else {
            return (0..self.len() as u32).collect();
        };
        let total = entries.len();
        if total == 0 {
            return Vec::new();
        }
        Self::ensure_sorted_mem(entries, sorted, pool);
        let guard = sorted.read();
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
            if pool.get_bytes(entries[bs as usize].val_id)
                <= pool.get_bytes(entries[ts as usize].val_id)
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

    /// Access `Mem` entries directly (used by `index_image` when serializing `Mem` labels).
    pub(super) fn mem_entries(&self) -> Option<&[LabelValueEntry]> {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => Some(entries),
            LabelStorage::Lazy(_) => None,
        }
    }

    /// O(log V + matches) prefix search over the sorted dictionary. Appends matching `slot`s
    /// into `out`.
    pub(super) fn prefix_slots(&self, pool: &StringPool, prefix: &[u8], out: &mut Vec<u32>) {
        match &self.storage {
            LabelStorage::Lazy(lazy) => lazy.collect_prefix_slots(prefix, pool, out),
            LabelStorage::Mem {
                entries, sorted, ..
            } => {
                if entries.is_empty() {
                    return;
                }
                Self::ensure_sorted_mem(entries, sorted, pool);
                let guard = sorted.read();
                let base_len = guard.indexed_len;
                let mut lo = 0usize;
                let mut hi = base_len;
                while lo < hi {
                    let mid = lo + (hi - lo) / 2;
                    let slot = guard.base_slot(mid);
                    if pool.get_bytes(entries[slot as usize].val_id) < prefix {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                for pos in lo..base_len {
                    let slot = guard.base_slot(pos);
                    if pool
                        .get_bytes(entries[slot as usize].val_id)
                        .starts_with(prefix)
                    {
                        out.push(slot);
                    } else {
                        break;
                    }
                }
                if !guard.tail_slots.is_empty() {
                    let start = guard.tail_slots.partition_point(|&slot| {
                        pool.get_bytes(entries[slot as usize].val_id) < prefix
                    });
                    for &slot in &guard.tail_slots[start..] {
                        if pool
                            .get_bytes(entries[slot as usize].val_id)
                            .starts_with(prefix)
                        {
                            out.push(slot);
                        } else {
                            break;
                        }
                    }
                }
            }
        }
    }

    fn ensure_trigram_mem(
        entries: &[LabelValueEntry],
        trigram: &RwLock<Option<TrigramIndex>>,
        pool: &StringPool,
    ) -> bool {
        let len = entries.len();
        if len <= TRIGRAM_THRESHOLD {
            return false;
        }
        let need_full_build = {
            let guard = trigram.read();
            match guard.as_ref() {
                Some(t) if t.indexed_len() == len => return true,
                Some(_) => false,
                None => true,
            }
        };
        if need_full_build {
            let built = TrigramIndex::build_parallel(entries, pool);
            let mut guard = trigram.write();
            if guard.as_ref().is_none_or(|t| t.indexed_len() < len) {
                *guard = Some(built);
            }
        } else {
            let mut guard = trigram.write();
            if let Some(t) = guard.as_mut() {
                t.update_incremental(entries, pool);
            }
        }
        true
    }

    /// Query persisted `MmapTrigram` (zero cold build!) or in-memory `TrigramIndex`.
    /// When a hydrated `Mem` label has a persisted `trigram_mmap` plus a small appended tail,
    /// combines `trigram_mmap` candidates with the small tail range `mm.indexed_len()..len`
    /// (verified downstream by SIMD `memmem` / regex) to avoid a full rebuild!
    fn query_trigram(
        &self,
        pool: &StringPool,
        mmap_q: impl FnOnce(&MmapTrigram) -> Option<RoaringBitmap>,
        mem_q: impl FnOnce(&TrigramIndex) -> Option<RoaringBitmap>,
    ) -> Option<RoaringBitmap> {
        match &self.storage {
            LabelStorage::Lazy(lazy) => lazy.trigram_mmap.as_ref().and_then(mmap_q),
            LabelStorage::Mem {
                entries,
                trigram,
                trigram_mmap,
                ..
            } => {
                if let Some(mm) = trigram_mmap {
                    let tail = entries.len().saturating_sub(mm.indexed_len());
                    if tail <= 2_048 {
                        let mut bmp = mmap_q(mm)?;
                        if tail > 0 {
                            bmp.insert_range((mm.indexed_len() as u32)..(entries.len() as u32));
                        }
                        return Some(bmp);
                    }
                }
                if !Self::ensure_trigram_mem(entries, trigram, pool) {
                    return None;
                }
                trigram.read().as_ref().and_then(mem_q)
            }
        }
    }

    pub(super) fn trigram_literal(&self, pool: &StringPool, lit: &[u8]) -> Option<RoaringBitmap> {
        if lit.len() < 3 {
            return None;
        }
        self.query_trigram(pool, |m| m.query_literal(lit), |t| t.query_literal(lit))
    }

    pub(super) fn trigram_required(
        &self,
        pool: &StringPool,
        lits: &[String],
    ) -> Option<RoaringBitmap> {
        if !lits.iter().any(|s| s.len() >= 3) {
            return None;
        }
        self.query_trigram(pool, |m| m.query_required(lits), |t| t.query_required(lits))
    }

    pub(super) fn trigram_any_of(
        &self,
        pool: &StringPool,
        lits: &[String],
    ) -> Option<RoaringBitmap> {
        if lits.is_empty() || lits.iter().any(|s| s.len() < 3) {
            return None;
        }
        self.query_trigram(pool, |m| m.query_any_of(lits), |t| t.query_any_of(lits))
    }

    pub(super) fn try_for_each_raw<'a, B>(
        &'a self,
        pool: &'a StringPool,
        mut f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => {
                for e in entries {
                    if let ControlFlow::Break(b) =
                        f(pool.get_str(e.val_id), e.first, e.many.as_deref())?
                    {
                        return Ok(ControlFlow::Break(b));
                    }
                }
                Ok(ControlFlow::Continue(()))
            }
            LabelStorage::Lazy(_) => self.try_for_each_sorted(pool, f),
        }
    }

    pub(super) fn try_for_each_postings_raw<B>(
        &self,
        mut f: impl FnMut(SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => {
                for e in entries {
                    if let ControlFlow::Break(b) = f(e.first, e.many.as_deref())? {
                        return Ok(ControlFlow::Break(b));
                    }
                }
                Ok(ControlFlow::Continue(()))
            }
            LabelStorage::Lazy(lazy) => {
                let data = lazy.backing.as_slice();
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        let (first, many) = decode_shard_entry(data, sh, local)?;
                        if let ControlFlow::Break(b) = f(first, many.as_ref())? {
                            return Ok(ControlFlow::Break(b));
                        }
                    }
                }
                Ok(ControlFlow::Continue(()))
            }
        }
    }

    pub(super) fn for_each_value<'a>(
        &'a self,
        pool: &'a StringPool,
        mut f: impl FnMut(&'a str, Cow<'a, Postings>) -> Result<()>,
    ) -> Result<()> {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => {
                for e in entries {
                    f(pool.get_str(e.val_id), e.postings())?;
                }
                Ok(())
            }
            LabelStorage::Lazy(lazy) => {
                let data = lazy.backing.as_slice();
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        let vid = sh.val_id(data, local);
                        let p = decode_shard_posting(data, sh, local)?;
                        f(pool.get_str(vid), Cow::Owned(p))?;
                    }
                }
                Ok(())
            }
        }
    }

    pub(super) fn collect_value_strs<'a>(&'a self, pool: &'a StringPool) -> Vec<&'a str> {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => {
                entries.iter().map(|e| pool.get_str(e.val_id)).collect()
            }
            LabelStorage::Lazy(lazy) => {
                let data = lazy.backing.as_slice();
                let mut out = Vec::with_capacity(lazy.total_values);
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        out.push(pool.get_str(sh.val_id(data, local)));
                    }
                }
                out
            }
        }
    }

    pub(super) fn collect_value_counts<'a>(
        &'a self,
        pool: &'a StringPool,
    ) -> Vec<(&'a str, usize)> {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => entries
                .iter()
                .map(|e| (pool.get_str(e.val_id), e.posting_len()))
                .collect(),
            LabelStorage::Lazy(lazy) => {
                let data = lazy.backing.as_slice();
                let mut out = Vec::with_capacity(lazy.total_values);
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        let vid = sh.val_id(data, local);
                        let len = sh.posting_len(data, local);
                        out.push((pool.get_str(vid), len));
                    }
                }
                out
            }
        }
    }

    pub(super) fn total_posting_count(&self) -> usize {
        match &self.storage {
            LabelStorage::Mem { entries, .. } => {
                entries.iter().map(LabelValueEntry::posting_len).sum()
            }
            LabelStorage::Lazy(lazy) => {
                let data = lazy.backing.as_slice();
                let mut sum = 0usize;
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        sum += sh.posting_len(data, local);
                    }
                }
                sum
            }
        }
    }
}
