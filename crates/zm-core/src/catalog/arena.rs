//! Zero-recheck UTF-8 paged byte arena and global deduplicated string pool.
use anyhow::{Context, Result, bail, ensure};
use hashbrown::{HashTable, hash_table::Entry};
use rayon::prelude::*;
use std::hash::BuildHasher;

pub(super) const PAGE_SHIFT: usize = 22;
pub(super) const PAGE_LEN: usize = 1 << PAGE_SHIFT;
pub(super) const PAGE_MASK: usize = PAGE_LEN - 1;

pub(super) fn push_paged(pages: &mut Vec<Vec<u8>>, bytes: &[u8]) -> usize {
    if pages
        .last()
        .is_none_or(|p| p.len() + bytes.len() > PAGE_LEN)
    {
        pages.push(Vec::with_capacity(PAGE_LEN));
    }
    let idx = pages.len() - 1;
    let off = (idx << PAGE_SHIFT) | pages[idx].len();
    pages[idx].extend_from_slice(bytes);
    off
}

#[derive(Default)]
pub(super) struct StringPool {
    pages: Vec<Vec<u8>>,
    spans: Vec<u64>,
    table: HashTable<u32>,
    hasher: foldhash::fast::RandomState,
}
impl StringPool {
    pub(super) fn with_capacity(n: usize) -> Self {
        Self {
            spans: Vec::with_capacity(n),
            table: HashTable::with_capacity(n),
            ..Self::default()
        }
    }
    pub(super) fn len(&self) -> usize {
        self.spans.len()
    }
    #[inline]
    fn span_slice(pages: &[Vec<u8>], sp: u64) -> &[u8] {
        let (o, l) = ((sp >> 16) as usize, (sp & 0xFFFF) as usize);
        &pages[o >> PAGE_SHIFT][o & PAGE_MASK..][..l]
    }
    #[inline]
    pub(super) fn get_bytes(&self, id: u32) -> &[u8] {
        Self::span_slice(&self.pages, self.spans[id as usize])
    }
    #[inline]
    pub(super) fn get_str(&self, id: u32) -> &str {
        unsafe { std::str::from_utf8_unchecked(self.get_bytes(id)) }
    }
    #[inline]
    pub(super) fn get(&self, s: &str) -> Option<u32> {
        let b = s.as_bytes();
        self.table
            .find(self.hasher.hash_one(b), |&id| self.get_bytes(id) == b)
            .copied()
    }
    #[inline]
    pub(super) fn intern_bytes(&mut self, bytes: &[u8]) -> Result<(u32, bool)> {
        let h = self.hasher.hash_one(bytes);
        if let Some(&id) = self.table.find(h, |&id| self.get_bytes(id) == bytes) {
            return Ok((id, false));
        }
        ensure!(
            bytes.len() <= u16::MAX as usize && self.spans.len() < u32::MAX as usize,
            "string pool limit"
        );
        std::str::from_utf8(bytes)?;
        let (id, off) = (self.spans.len() as u32, push_paged(&mut self.pages, bytes));
        self.spans.push(((off as u64) << 16) | (bytes.len() as u64));
        let (pages, spans, hasher) = (&self.pages, &self.spans, &self.hasher);
        self.table.insert_unique(h, id, |&e| {
            hasher.hash_one(Self::span_slice(pages, spans[e as usize]))
        });
        Ok((id, true))
    }
    pub(super) fn serialize_snapshot(&self, count: usize) -> (Vec<u8>, Vec<u8>) {
        let total: usize = self.spans[..count]
            .iter()
            .map(|&s| (s & 0xFFFF) as usize)
            .sum();
        let (mut lens, mut raw) = (Vec::with_capacity(count * 2), Vec::with_capacity(total));
        for id in 0..count as u32 {
            let b = self.get_bytes(id);
            lens.extend_from_slice(&(b.len() as u16).to_le_bytes());
            raw.extend_from_slice(b);
        }
        (lens, raw)
    }
    pub(super) fn from_snapshot_bytes(lens_bytes: &[u8], raw: &[u8]) -> Result<Self> {
        ensure!(
            lens_bytes.len().is_multiple_of(2),
            "odd snapshot length table"
        );
        let count = lens_bytes.len() / 2;
        ensure!(count <= u32::MAX as usize, "snapshot string count overflow");
        let (mut spans, mut ranges, mut pos, mut start, mut plen) = (
            Vec::with_capacity(count),
            Vec::new(),
            0usize,
            0usize,
            0usize,
        );
        for chunk in lens_bytes.as_chunks::<2>().0 {
            let len = u16::from_le_bytes(*chunk) as usize;
            let next = pos
                .checked_add(len)
                .filter(|&n| n <= raw.len())
                .context("snapshot OOB")?;
            ensure!(
                len == 0 || (raw[pos] & 0xC0) != 0x80,
                "split UTF-8 codepoint"
            );
            if plen > 0 && plen + len > PAGE_LEN {
                ranges.push((start, pos));
                (start, plen) = (pos, 0);
            }
            spans.push((((ranges.len() << PAGE_SHIFT | plen) as u64) << 16) | len as u64);
            (plen, pos) = (plen + len, next);
        }
        ensure!(pos == raw.len(), "trailing bytes in string pool");
        if count > 0 {
            ranges.push((start, pos));
        }
        let pages: Vec<_> = ranges
            .par_iter()
            .map(|&(a, b)| -> Result<Vec<u8>> {
                std::str::from_utf8(&raw[a..b])?;
                let mut p = Vec::with_capacity(PAGE_LEN.max(b - a));
                p.extend_from_slice(&raw[a..b]);
                Ok(p)
            })
            .collect::<Result<_>>()?;
        let (hasher, get) = (foldhash::fast::RandomState::default(), |i: usize| {
            Self::span_slice(&pages, spans[i])
        });
        let hashes: Vec<u64> = (0..count)
            .into_par_iter()
            .with_min_len(4_096)
            .map(|i| hasher.hash_one(get(i)))
            .collect();
        let mut table = HashTable::with_capacity(count);
        for (i, &h) in hashes.iter().enumerate() {
            let b = get(i);
            match table.entry(h, |&e| get(e as usize) == b, |&e| hashes[e as usize]) {
                Entry::Occupied(_) => bail!("duplicate string in snapshot"),
                Entry::Vacant(s) => {
                    s.insert(i as u32);
                }
            }
        }
        Ok(Self {
            pages,
            spans,
            table,
            hasher,
        })
    }
}
