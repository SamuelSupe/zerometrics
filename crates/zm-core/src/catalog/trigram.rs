//! Adaptive 16-shard 3-byte trigram index (in-memory & `mmap`-backed in `ZMPS0003`).
use super::ValueId;
use super::arena::StringPool;
use super::index::{IndexBacking, par_ranges, ser_bmp};
use super::values::LabelValueEntry;
use anyhow::{Context, Result, ensure};
use hashbrown::HashMap;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::sync::Arc;

pub(super) const TRIGRAM_THRESHOLD: usize = 4_096;
const DIR_LEN: usize = 12;
const BUCKETS: usize = 16;
type Map<V> = HashMap<u32, V, foldhash::fast::RandomState>;

fn pack3(w: &[u8]) -> u32 {
    ((w[0] as u32) << 16) | ((w[1] as u32) << 8) | w[2] as u32
}
fn bucket_of(g: u32) -> usize {
    (g.wrapping_mul(0x9E37_79B1) >> 28) as usize
}
fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}

fn unique_trigrams<'a>(lits: impl IntoIterator<Item = &'a [u8]>) -> Vec<u32> {
    let mut out = Vec::new();
    for g in lits.into_iter().flat_map(|b| b.windows(3).map(pack3)) {
        if !out.contains(&g) {
            out.push(g);
        }
    }
    out
}

fn intersect_grams<T>(
    grams: &[u32],
    mut get: impl FnMut(u32) -> Option<T>,
    key: impl Fn(&T) -> usize,
    mut first: impl FnMut(T) -> Option<RoaringBitmap>,
    mut and_into: impl FnMut(&mut RoaringBitmap, T) -> Option<()>,
) -> Option<RoaringBitmap> {
    if grams.is_empty() {
        return None;
    }
    let Some(mut es): Option<Vec<_>> = grams.iter().map(|&g| get(g)).collect() else {
        return Some(RoaringBitmap::new());
    };
    es.sort_unstable_by_key(key);
    let mut it = es.into_iter();
    let mut acc = first(it.next()?)?;
    for e in it.take(15) {
        if acc.len() <= 64 {
            break;
        }
        and_into(&mut acc, e)?;
    }
    Some(acc)
}

pub(super) trait TrigramLookup {
    fn query_grams(&self, grams: &[u32]) -> Option<RoaringBitmap>;
    fn query_required(&self, lits: &[String]) -> Option<RoaringBitmap> {
        let g = unique_trigrams(lits.iter().map(String::as_bytes));
        (!g.is_empty()).then(|| self.query_grams(&g)).flatten()
    }
    fn query_any_of(&self, lits: &[String]) -> Option<RoaringBitmap> {
        if lits.is_empty() || lits.iter().any(|s| s.len() < 3) {
            return None;
        }
        lits.iter().try_fold(RoaringBitmap::new(), |mut acc, lit| {
            acc |= self.query_grams(&unique_trigrams([lit.as_bytes()]))?;
            Some(acc)
        })
    }
}

#[derive(Clone)]
pub(super) struct MmapTrigram {
    backing: Arc<IndexBacking>,
    offset: usize,
    len: usize,
    count: usize,
    indexed_len: usize,
}
impl MmapTrigram {
    pub(super) fn from_backing(
        backing: Arc<IndexBacking>,
        offset: usize,
        len: usize,
        exp: usize,
    ) -> Result<Self> {
        let data = backing.as_slice();
        ensure!(
            len >= 8 && offset.checked_add(len).is_some_and(|e| e <= data.len()),
            "trigram OOB"
        );
        let sec = &data[offset..offset + len];
        let (count, indexed_len) = (u32_at(sec, 0) as usize, u32_at(sec, 4) as usize);
        let base = count
            .checked_mul(DIR_LEN)
            .and_then(|n| n.checked_add(8))
            .context("dir")?;
        ensure!(indexed_len == exp && base <= len, "bad trigram header");
        let (plen, mut prev) = (len - base, None::<u32>);
        for i in 0..count {
            let p = 8 + i * DIR_LEN;
            let (g, rel, blen) = (
                u32_at(sec, p),
                u32_at(sec, p + 4) as usize,
                u32_at(sec, p + 8) as usize,
            );
            ensure!(
                g <= 0x00ff_ffff
                    && prev.is_none_or(|x| x < g)
                    && rel.checked_add(blen).is_some_and(|e| e <= plen),
                "bad trigram dir"
            );
            prev = Some(g);
        }
        Ok(Self {
            backing,
            offset,
            len,
            count,
            indexed_len,
        })
    }
    pub(super) fn raw_section(&self) -> &[u8] {
        &self.backing.as_slice()[self.offset..self.offset + self.len]
    }
    fn find_dir(&self, target: u32) -> Option<(usize, usize)> {
        let (sec, mut lo, mut hi) = (self.raw_section(), 0, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let p = 8 + mid * DIR_LEN;
            match u32_at(sec, p).cmp(&target) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    return Some((u32_at(sec, p + 4) as usize, u32_at(sec, p + 8) as usize));
                }
            }
        }
        None
    }
    fn decode(&self, (rel, blen): (usize, usize)) -> Option<RoaringBitmap> {
        let start = (8 + self.count * DIR_LEN).checked_add(rel)?;
        let mut sl = self.raw_section().get(start..start.checked_add(blen)?)?;
        let mut bmp = RoaringBitmap::deserialize_from(&mut sl).ok()?;
        if !sl.is_empty() || bmp.max().is_some_and(|m| m as usize >= self.indexed_len) {
            return None;
        }
        bmp.remove_run_compression();
        Some(bmp)
    }
}
impl TrigramLookup for MmapTrigram {
    fn query_grams(&self, grams: &[u32]) -> Option<RoaringBitmap> {
        intersect_grams(
            grams,
            |g| self.find_dir(g),
            |e| e.1,
            |e| self.decode(e),
            |a, e| {
                *a &= self.decode(e)?;
                Some(())
            },
        )
    }
}

pub(super) struct TrigramIndex {
    shards: [Map<RoaringBitmap>; BUCKETS],
    base_slot: usize,
    indexed_len: usize,
}
impl TrigramIndex {
    pub(super) fn indexed_len(&self) -> usize {
        self.indexed_len
    }
    pub(super) fn build_parallel(
        len: usize,
        vid_at: impl Fn(usize) -> ValueId + Sync,
        base_slot: usize,
        pool: &StringPool,
    ) -> Self {
        let cbs = par_ranges(0, len, |s, e| {
            let mut bs: [Map<Vec<u32>>; BUCKETS] = std::array::from_fn(|_| Map::default());
            for idx in s..e {
                let slot = (base_slot + idx) as u32;
                for g in pool.get_bytes(vid_at(idx)).windows(3).map(pack3) {
                    let v = bs[bucket_of(g)].entry(g).or_default();
                    if v.last() != Some(&slot) {
                        v.push(slot);
                    }
                }
            }
            bs
        });
        let shards: Vec<_> = (0..BUCKETS)
            .into_par_iter()
            .map(|b| {
                let mut out = Map::<RoaringBitmap>::default();
                for cb in &cbs {
                    for (&g, slots) in &cb[b] {
                        out.entry(g).or_default().extend(slots.iter().copied());
                    }
                }
                out
            })
            .collect();
        Self {
            shards: shards.try_into().unwrap_or_else(|_| unreachable!()),
            base_slot,
            indexed_len: len,
        }
    }
    pub(super) fn serialize_section(&self) -> Result<Vec<u8>> {
        let mut keys: Vec<u32> = self.shards.iter().flat_map(|s| s.keys().copied()).collect();
        keys.sort_unstable();
        let enc: Vec<Vec<u8>> = keys
            .par_iter()
            .map(|&g| ser_bmp(&self.shards[bucket_of(g)][&g]))
            .collect::<Result<_>>()?;
        let mut out =
            Vec::with_capacity(8 + keys.len() * DIR_LEN + enc.iter().map(Vec::len).sum::<usize>());
        let mut rel = 0u32;
        let push = |out: &mut Vec<u8>, w: u32| out.extend_from_slice(&w.to_le_bytes());
        push(&mut out, u32::try_from(keys.len()).context("cnt")?);
        push(&mut out, u32::try_from(self.indexed_len).context("len")?);
        for (&g, buf) in keys.iter().zip(&enc) {
            let blen = u32::try_from(buf.len()).context("trigram bmp")?;
            push(&mut out, g);
            push(&mut out, rel);
            push(&mut out, blen);
            rel = rel.checked_add(blen).context("trigram > 4 GiB")?;
        }
        enc.iter().for_each(|b| out.extend_from_slice(b));
        Ok(out)
    }
    pub(super) fn update_incremental(
        &mut self,
        base_len: usize,
        entries: &[LabelValueEntry],
        pool: &StringPool,
    ) {
        let (start, end) = (self.base_slot + self.indexed_len, base_len + entries.len());
        for slot in start..end {
            let b = pool.get_bytes(entries[slot - base_len].val_id);
            for g in b.windows(3).map(pack3) {
                let _ = self.shards[bucket_of(g)]
                    .entry(g)
                    .or_default()
                    .try_push(slot as u32);
            }
        }
        self.indexed_len = end - self.base_slot;
    }
}
impl TrigramLookup for TrigramIndex {
    fn query_grams(&self, grams: &[u32]) -> Option<RoaringBitmap> {
        intersect_grams(
            grams,
            |g| self.shards[bucket_of(g)].get(&g),
            |b| b.len() as usize,
            |b| Some(b.clone()),
            |a, b| {
                *a &= b;
                Some(())
            },
        )
    }
}
