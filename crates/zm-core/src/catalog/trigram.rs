//! Adaptive 3-byte trigram inverted index over a single label's distinct value slots.
//!
//! Activated automatically for any label name whose distinct value cardinality exceeds
//! [`TRIGRAM_THRESHOLD`]. Indexes dense local value slots (`0..entries.len()`), NOT
//! `SeriesId`s, so memory scales only with distinct label values and supports instant
//! trigram intersection for substring / HIR required-literal regex queries.
use super::arena::StringPool;
use super::values::LabelValueEntry;
use hashbrown::HashMap;
use rayon::prelude::*;
use roaring::RoaringBitmap;

/// Distinct value count above which a label builds an adaptive trigram index on regex queries.
pub(super) const TRIGRAM_THRESHOLD: usize = 4_096;

/// Stop intersecting additional trigrams once candidate slots drop to or below this count
/// (SIMD `memchr::memmem` / regex verification over <= 64 candidates is faster than more
/// bitmap intersections).
const SHORT_CIRCUIT_CANDIDATES: u64 = 64;

/// Maximum number of trigrams extracted from a single literal (sorted smallest-first).
const MAX_QUERY_TRIGRAMS: usize = 16;

#[inline]
fn pack_trigram(b0: u8, b1: u8, b2: u8) -> u32 {
    ((b0 as u32) << 16) | ((b1 as u32) << 8) | (b2 as u32)
}

pub(super) struct TrigramIndex {
    map: HashMap<u32, RoaringBitmap, foldhash::fast::RandomState>,
    indexed_len: usize,
}

impl TrigramIndex {
    #[inline]
    pub(super) fn indexed_len(&self) -> usize {
        self.indexed_len
    }

    /// Build a trigram index over `entries` in parallel across chunks while maintaining
    /// strictly ascending slot order for zero-sort `RoaringBitmap::from_sorted_iter`.
    pub(super) fn build_parallel(entries: &[LabelValueEntry], pool: &StringPool) -> Self {
        let len = entries.len();
        if len == 0 {
            return Self {
                map: HashMap::with_hasher(foldhash::fast::RandomState::default()),
                indexed_len: 0,
            };
        }
        let threads = rayon::current_num_threads().max(1);
        let chunk_size = (len / (threads * 2)).max(4_096);
        let num_chunks = len.div_ceil(chunk_size);

        // Phase 1: Parallel extraction per contiguous slot range. Within each chunk, slots
        // are strictly ascending, so `v.last() != Some(&slot)` deduplicates repeated trigrams
        // in the same string in O(1) without a per-string HashSet.
        let chunk_maps: Vec<HashMap<u32, Vec<u32>, foldhash::fast::RandomState>> = (0..num_chunks)
            .into_par_iter()
            .map(|chunk_idx| {
                let start = chunk_idx * chunk_size;
                let end = (start + chunk_size).min(len);
                let mut local: HashMap<u32, Vec<u32>, foldhash::fast::RandomState> =
                    HashMap::with_capacity_and_hasher(4096, foldhash::fast::RandomState::default());
                for (offset, entry) in entries[start..end].iter().enumerate() {
                    let slot = (start + offset) as u32;
                    let bytes = pool.get_bytes(entry.val_id);
                    if bytes.len() < 3 {
                        continue;
                    }
                    for w in bytes.windows(3) {
                        let g = pack_trigram(w[0], w[1], w[2]);
                        let vec = local.entry(g).or_default();
                        if vec.last() != Some(&slot) {
                            vec.push(slot);
                        }
                    }
                }
                local
            })
            .collect();

        // Phase 2: Merge chunk vectors in ascending chunk order so every bitmap is built
        // from strictly sorted slots. Partition trigrams across `buckets` to parallelize
        // RoaringBitmap construction cleanly.
        const BUCKETS: usize = 16;
        let bucket_maps: Vec<HashMap<u32, RoaringBitmap, foldhash::fast::RandomState>> = (0
            ..BUCKETS)
            .into_par_iter()
            .map(|bucket| {
                let mut out: HashMap<u32, RoaringBitmap, foldhash::fast::RandomState> =
                    HashMap::with_hasher(foldhash::fast::RandomState::default());
                for cm in &chunk_maps {
                    for (&g, slots) in cm {
                        if ((g.wrapping_mul(0x9E37_79B1)) >> 28) as usize == bucket {
                            let bmp = out.entry(g).or_default();
                            bmp.extend(slots.iter().copied());
                        }
                    }
                }
                out
            })
            .collect();

        let total_keys: usize = bucket_maps.iter().map(HashMap::len).sum();
        let mut map =
            HashMap::with_capacity_and_hasher(total_keys, foldhash::fast::RandomState::default());
        for bm in bucket_maps {
            map.extend(bm);
        }
        Self {
            map,
            indexed_len: len,
        }
    }

    /// Incrementally index newly appended slots in `self.indexed_len..entries.len()`.
    pub(super) fn update_incremental(&mut self, entries: &[LabelValueEntry], pool: &StringPool) {
        let len = entries.len();
        if self.indexed_len >= len {
            return;
        }
        for (offset, entry) in entries[self.indexed_len..len].iter().enumerate() {
            let slot = (self.indexed_len + offset) as u32;
            let bytes = pool.get_bytes(entry.val_id);
            if bytes.len() < 3 {
                continue;
            }
            for w in bytes.windows(3) {
                let g = pack_trigram(w[0], w[1], w[2]);
                let bmp = self.map.entry(g).or_default();
                // Slots are strictly increasing across entries; duplicate trigrams in the
                // same string will hit `try_push` returning `Err` and are ignored cleanly.
                let _ = bmp.try_push(slot);
            }
        }
        self.indexed_len = len;
    }

    /// Return candidate `slot`s that contain every 3-byte window of `lit`.
    /// Returns `None` if `lit.len() < 3` (trigrams cannot filter `< 3` bytes).
    /// Returns `Some(empty)` immediately if any trigram of `lit` is absent.
    pub(super) fn query_literal(&self, lit: &[u8]) -> Option<RoaringBitmap> {
        if lit.len() < 3 {
            return None;
        }
        let mut bitmaps: Vec<&RoaringBitmap> = Vec::with_capacity(lit.len() - 2);
        let mut seen: Vec<u32> = Vec::with_capacity(lit.len() - 2);
        for w in lit.windows(3) {
            let g = pack_trigram(w[0], w[1], w[2]);
            if seen.contains(&g) {
                continue;
            }
            seen.push(g);
            let Some(bmp) = self.map.get(&g) else {
                return Some(RoaringBitmap::new());
            };
            bitmaps.push(bmp);
        }
        Some(Self::intersect_sorted_refs(bitmaps))
    }

    /// Return candidate `slot`s that contain ALL required literals (for literals with len >= 3).
    /// Returns `None` if no literal has len >= 3.
    pub(super) fn query_required(&self, lits: &[String]) -> Option<RoaringBitmap> {
        let mut bitmaps: Vec<&RoaringBitmap> = Vec::new();
        let mut seen: Vec<u32> = Vec::new();
        for lit in lits {
            let bytes = lit.as_bytes();
            if bytes.len() < 3 {
                continue;
            }
            for w in bytes.windows(3) {
                let g = pack_trigram(w[0], w[1], w[2]);
                if seen.contains(&g) {
                    continue;
                }
                seen.push(g);
                let Some(bmp) = self.map.get(&g) else {
                    return Some(RoaringBitmap::new());
                };
                bitmaps.push(bmp);
            }
        }
        if bitmaps.is_empty() {
            return None;
        }
        Some(Self::intersect_sorted_refs(bitmaps))
    }

    /// Return candidate `slot`s matching AT LEAST ONE literal in `lits` (requires every literal
    /// to have len >= 3 so the union is a sound superset).
    pub(super) fn query_any_of(&self, lits: &[String]) -> Option<RoaringBitmap> {
        if lits.is_empty() || lits.iter().any(|s| s.len() < 3) {
            return None;
        }
        let mut acc = RoaringBitmap::new();
        for lit in lits {
            acc |= self.query_literal(lit.as_bytes())?;
        }
        Some(acc)
    }

    fn intersect_sorted_refs(mut bitmaps: Vec<&RoaringBitmap>) -> RoaringBitmap {
        if bitmaps.is_empty() {
            return RoaringBitmap::new();
        }
        bitmaps.sort_unstable_by_key(|b| b.len());
        let first = bitmaps[0];
        if bitmaps.len() == 1 || first.is_empty() {
            return first.clone();
        }
        // When the smallest trigram bitmap is already tiny, filter its slots directly
        // against the remaining bitmaps without cloning/allocating intermediate containers.
        if first.len() <= SHORT_CIRCUIT_CANDIDATES {
            let rest = &bitmaps[1..bitmaps.len().min(MAX_QUERY_TRIGRAMS)];
            let mut acc = RoaringBitmap::new();
            for slot in first.iter() {
                if rest.iter().all(|b| b.contains(slot)) {
                    let _ = acc.try_push(slot);
                }
            }
            return acc;
        }
        let mut acc = first.clone();
        for bmp in bitmaps.iter().skip(1).take(MAX_QUERY_TRIGRAMS - 1) {
            acc &= *bmp;
            if acc.is_empty() || acc.len() <= SHORT_CIRCUIT_CANDIDATES {
                break;
            }
        }
        acc
    }
}
