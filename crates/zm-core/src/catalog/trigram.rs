//! Adaptive 3-byte trigram inverted index (both in-memory and zero-startup-decode
//! `mmap`-backed on-disk format persisted in `ZMPS0003`).
//!
//! Activated automatically for any label name whose distinct value cardinality exceeds
//! [`TRIGRAM_THRESHOLD`]. Indexes dense local value slots (`0..V`), NOT `SeriesId`s,
//! so memory scales only with distinct label values and cold regex queries resolve in
//! sub-millisecond time without rebuilding trigrams after restart.
use super::ValueId;
use super::arena::StringPool;
use super::index::IndexBacking;
use super::values::LabelValueEntry;
use anyhow::{Result, ensure};
use hashbrown::HashMap;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::sync::Arc;

/// Distinct value count above which a label builds & persists an adaptive trigram index.
pub(super) const TRIGRAM_THRESHOLD: usize = 4_096;

/// Stop intersecting additional trigrams once candidate slots drop to or below this count.
const SHORT_CIRCUIT_CANDIDATES: u64 = 64;

/// Maximum number of trigrams intersected for a single literal (sorted smallest-first).
const MAX_QUERY_TRIGRAMS: usize = 16;

const DIR_ENTRY_LEN: usize = 12;

#[inline]
fn pack_trigram(b0: u8, b1: u8, b2: u8) -> u32 {
    ((b0 as u32) << 16) | ((b1 as u32) << 8) | (b2 as u32)
}

#[inline]
fn bucket_of(g: u32) -> usize {
    ((g.wrapping_mul(0x9E37_79B1)) >> 28) as usize
}

/// Zero-startup-decode `mmap`-backed sorted trigram lookup table stored inside `ZMPS0003`.
///
/// Layout:
/// - `[0..4]`: `trigram_count: u32` (`T`)
/// - `[4..8]`: `indexed_len: u32` (`V`)
/// - `[8 .. 8 + 12*T]`: sorted directory of `(trigram: u32, rel_offset: u32, byte_len: u32)`
/// - `[8 + 12*T .. len]`: concatenated run-optimized `RoaringBitmap` payloads.
#[derive(Clone)]
pub(super) struct MmapTrigram {
    backing: Arc<IndexBacking>,
    offset: usize,
    len: usize,
    trigram_count: usize,
    indexed_len: usize,
}

impl MmapTrigram {
    pub(super) fn from_backing(
        backing: Arc<IndexBacking>,
        offset: usize,
        len: usize,
        expected_indexed_len: usize,
    ) -> Result<Self> {
        let data = backing.as_slice();
        ensure!(
            len >= 8 && offset.checked_add(len).is_some_and(|e| e <= data.len()),
            "trigram section out of bounds"
        );
        let sec = &data[offset..offset + len];
        let trigram_count = u32::from_le_bytes(sec[0..4].try_into().unwrap()) as usize;
        let indexed_len = u32::from_le_bytes(sec[4..8].try_into().unwrap()) as usize;
        ensure!(
            indexed_len == expected_indexed_len,
            "trigram indexed_len mismatch"
        );
        let dir_bytes = trigram_count
            .checked_mul(DIR_ENTRY_LEN)
            .and_then(|n| n.checked_add(8))
            .ok_or_else(|| anyhow::anyhow!("trigram directory overflow"))?;
        ensure!(dir_bytes <= len, "truncated trigram directory");
        Ok(Self {
            backing,
            offset,
            len,
            trigram_count,
            indexed_len,
        })
    }

    #[inline]
    pub(super) fn indexed_len(&self) -> usize {
        self.indexed_len
    }

    #[inline]
    pub(super) fn raw_section(&self) -> &[u8] {
        &self.backing.as_slice()[self.offset..self.offset + self.len]
    }

    /// O(log T) binary search in the `mmap` trigram directory returning `(payload_rel_off, byte_len)`.
    #[inline]
    fn find_dir_entry(&self, target: u32) -> Option<(usize, usize)> {
        let sec = self.raw_section();
        let mut lo = 0usize;
        let mut hi = self.trigram_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let pos = 8 + mid * DIR_ENTRY_LEN;
            let g = u32::from_le_bytes(sec[pos..pos + 4].try_into().unwrap());
            if g < target {
                lo = mid + 1;
            } else if g > target {
                hi = mid;
            } else {
                let rel = u32::from_le_bytes(sec[pos + 4..pos + 8].try_into().unwrap()) as usize;
                let blen = u32::from_le_bytes(sec[pos + 8..pos + 12].try_into().unwrap()) as usize;
                return Some((rel, blen));
            }
        }
        None
    }

    fn decode_bitmap(&self, rel: usize, blen: usize) -> Option<RoaringBitmap> {
        let sec = self.raw_section();
        let payload_base = 8 + self.trigram_count * DIR_ENTRY_LEN;
        let start = payload_base.checked_add(rel)?;
        let end = start.checked_add(blen)?;
        if end > sec.len() {
            return None;
        }
        let mut slice = &sec[start..end];
        let mut bmp = RoaringBitmap::deserialize_from(&mut slice).ok()?;
        if !slice.is_empty() || bmp.max().is_some_and(|m| m as usize >= self.indexed_len) {
            return None;
        }
        // Avoid `IntervalStore` bit-by-bit intersections in roaring 0.11.
        bmp.remove_run_compression();
        Some(bmp)
    }

    fn intersect_entries(&self, mut entries: Vec<(usize, usize)>) -> Option<RoaringBitmap> {
        if entries.is_empty() {
            return Some(RoaringBitmap::new());
        }
        // Deserialize smallest serialized bitmaps first (strong proxy for smallest cardinality).
        entries.sort_unstable_by_key(|&(_, blen)| blen);
        let mut acc = self.decode_bitmap(entries[0].0, entries[0].1)?;
        if entries.len() == 1 || acc.is_empty() {
            return Some(acc);
        }
        for &(rel, blen) in entries.iter().skip(1).take(MAX_QUERY_TRIGRAMS - 1) {
            let next = self.decode_bitmap(rel, blen)?;
            acc &= next;
            if acc.is_empty() || acc.len() <= SHORT_CIRCUIT_CANDIDATES {
                break;
            }
        }
        Some(acc)
    }

    pub(super) fn query_literal(&self, lit: &[u8]) -> Option<RoaringBitmap> {
        if lit.len() < 3 {
            return None;
        }
        let mut entries: Vec<(usize, usize)> = Vec::with_capacity(lit.len() - 2);
        let mut seen: Vec<u32> = Vec::with_capacity(lit.len() - 2);
        for w in lit.windows(3) {
            let g = pack_trigram(w[0], w[1], w[2]);
            if seen.contains(&g) {
                continue;
            }
            seen.push(g);
            let Some(entry) = self.find_dir_entry(g) else {
                return Some(RoaringBitmap::new());
            };
            entries.push(entry);
        }
        self.intersect_entries(entries)
    }

    pub(super) fn query_required(&self, lits: &[String]) -> Option<RoaringBitmap> {
        let mut entries: Vec<(usize, usize)> = Vec::new();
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
                let Some(entry) = self.find_dir_entry(g) else {
                    return Some(RoaringBitmap::new());
                };
                entries.push(entry);
            }
        }
        if entries.is_empty() {
            return None;
        }
        self.intersect_entries(entries)
    }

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

    /// Build and serialize a compact `MmapTrigram` section directly over a sorted list of
    /// `ValueId`s (`0..sorted_vids.len()`, used during `Catalog::index_image`).
    pub(super) fn serialize_for_sorted_vids(
        sorted_vids: &[ValueId],
        pool: &StringPool,
    ) -> Result<Vec<u8>> {
        let idx = TrigramIndex::build_parallel_vids(sorted_vids, pool);
        idx.serialize_section()
    }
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

    /// Build a trigram index over `entries` in parallel with 16-way pre-bucketed extraction
    /// so Phase 2 merges each bucket once without rescanning all chunks.
    pub(super) fn build_parallel(entries: &[LabelValueEntry], pool: &StringPool) -> Self {
        let vids: Vec<ValueId> = entries.iter().map(|e| e.val_id).collect();
        Self::build_parallel_vids(&vids, pool)
    }

    /// Build a trigram index over a slice of `ValueId`s (slot = index in slice) in parallel.
    pub(super) fn build_parallel_vids(vids: &[ValueId], pool: &StringPool) -> Self {
        let len = vids.len();
        if len == 0 {
            return Self {
                map: HashMap::with_hasher(foldhash::fast::RandomState::default()),
                indexed_len: 0,
            };
        }
        const BUCKETS: usize = 16;
        let threads = rayon::current_num_threads().max(1);
        let chunk_size = (len / (threads * 2)).max(4_096);
        let num_chunks = len.div_ceil(chunk_size);

        // Phase 1: Parallel extraction per contiguous slot range directly into 16 pre-sharded
        // bucket maps so Phase 2 touches each bucket strictly once.
        let chunk_buckets: Vec<[HashMap<u32, Vec<u32>, foldhash::fast::RandomState>; BUCKETS]> = (0
            ..num_chunks)
            .into_par_iter()
            .map(|chunk_idx| {
                let start = chunk_idx * chunk_size;
                let end = (start + chunk_size).min(len);
                let mut buckets: [HashMap<u32, Vec<u32>, foldhash::fast::RandomState>; BUCKETS] =
                    std::array::from_fn(|_| {
                        HashMap::with_capacity_and_hasher(
                            256,
                            foldhash::fast::RandomState::default(),
                        )
                    });
                for (offset, &vid) in vids[start..end].iter().enumerate() {
                    let slot = (start + offset) as u32;
                    let bytes = pool.get_bytes(vid);
                    if bytes.len() < 3 {
                        continue;
                    }
                    for w in bytes.windows(3) {
                        let g = pack_trigram(w[0], w[1], w[2]);
                        let vec = buckets[bucket_of(g)].entry(g).or_default();
                        if vec.last() != Some(&slot) {
                            vec.push(slot);
                        }
                    }
                }
                buckets
            })
            .collect();

        // Phase 2: Merge each bucket in parallel across ascending chunk order.
        let bucket_maps: Vec<HashMap<u32, RoaringBitmap, foldhash::fast::RandomState>> = (0
            ..BUCKETS)
            .into_par_iter()
            .map(|b| {
                let mut out: HashMap<u32, RoaringBitmap, foldhash::fast::RandomState> =
                    HashMap::with_hasher(foldhash::fast::RandomState::default());
                for cb in &chunk_buckets {
                    for (&g, slots) in &cb[b] {
                        let bmp = out.entry(g).or_default();
                        bmp.extend(slots.iter().copied());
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

    /// Serialize into the sorted-directory binary section read by [`MmapTrigram`].
    pub(super) fn serialize_section(&self) -> Result<Vec<u8>> {
        let mut keys: Vec<u32> = self.map.keys().copied().collect();
        keys.sort_unstable();
        let count = keys.len();
        // Serialize and run-optimize each trigram bitmap in parallel for compact disk footprint.
        let encoded: Vec<Vec<u8>> = keys
            .par_iter()
            .map(|g| -> Result<Vec<u8>> {
                let mut bmp = self.map[g].clone();
                bmp.optimize();
                let mut buf = Vec::with_capacity(bmp.serialized_size());
                bmp.serialize_into(&mut buf)?;
                Ok(buf)
            })
            .collect::<Result<Vec<_>>>()?;

        let payload_total: usize = encoded.iter().map(Vec::len).sum();
        let mut out = Vec::with_capacity(8 + count * DIR_ENTRY_LEN + payload_total);
        out.extend_from_slice(&(count as u32).to_le_bytes());
        out.extend_from_slice(&(self.indexed_len as u32).to_le_bytes());
        let mut rel = 0u32;
        for (&g, buf) in keys.iter().zip(&encoded) {
            out.extend_from_slice(&g.to_le_bytes());
            out.extend_from_slice(&rel.to_le_bytes());
            out.extend_from_slice(&(buf.len() as u32).to_le_bytes());
            rel = rel
                .checked_add(buf.len() as u32)
                .ok_or_else(|| anyhow::anyhow!("trigram payload exceeds 4 GiB"))?;
        }
        for buf in encoded {
            out.extend_from_slice(&buf);
        }
        Ok(out)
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
                let _ = bmp.try_push(slot);
            }
        }
        self.indexed_len = len;
    }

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
