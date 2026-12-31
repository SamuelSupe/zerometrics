//! Zero-recheck UTF-8 paged byte arena and global deduplicated string pool.
//!
//! Every string inserted into [`Utf8Arena`] is validated as UTF-8 at most once
//! upon insertion (or in parallel across aligned chunks during snapshot reload).
//! Read paths return `&str` without repeating `std::str::from_utf8` validation
//! across millions of label values.
use anyhow::{Result, bail, ensure};
use hashbrown::{HashTable, hash_table::Entry};
use rayon::prelude::*;
use std::hash::BuildHasher;

/// 4 MiB fixed-size arena pages (power of two for shift/mask addressing).
/// Every stored label name/value is `<= u16::MAX` (65,535 bytes), so a single
/// string always fits contiguously within one page without cross-page splits.
const ARENA_PAGE_SHIFT: usize = 22;
const ARENA_PAGE: usize = 1 << ARENA_PAGE_SHIFT;
const ARENA_PAGE_MASK: usize = ARENA_PAGE - 1;

/// Append-only paged byte arena that exclusively stores valid UTF-8 strings.
///
/// # Safety Invariant
/// Every `(offset << 16) | len` span stored in `StringPool::spans` points to bytes
/// validated as UTF-8 either via [`Self::push_str`] (`&str`) or via parallel
/// `std::str::from_utf8` validation in [`StringPool::from_snapshot_bytes`].
/// Existing pages are never mutated, truncated, or reallocated past `ARENA_PAGE`,
/// and no string spans across two pages. Therefore [`Self::get_str`] can soundly
/// reconstruct `&str` via `std::str::from_utf8_unchecked`.
#[derive(Default)]
pub(super) struct Utf8Arena {
    pages: Vec<Vec<u8>>,
}

impl Utf8Arena {
    #[inline]
    pub(super) fn push_str(&mut self, s: &str) -> u64 {
        let bytes = s.as_bytes();
        debug_assert!(bytes.len() <= u16::MAX as usize);
        if self
            .pages
            .last()
            .is_none_or(|p| p.len() + bytes.len() > ARENA_PAGE)
        {
            self.pages.push(Vec::with_capacity(ARENA_PAGE));
        }
        let page_no = self.pages.len() - 1;
        let page = self.pages.last_mut().unwrap();
        let offset = (page_no << ARENA_PAGE_SHIFT) | page.len();
        page.extend_from_slice(bytes);
        ((offset as u64) << 16) | (bytes.len() as u64)
    }

    #[inline]
    pub(super) fn get_bytes(&self, span: u64) -> &[u8] {
        let offset = (span >> 16) as usize;
        let len = (span & 0xFFFF) as usize;
        let page_no = offset >> ARENA_PAGE_SHIFT;
        let page_off = offset & ARENA_PAGE_MASK;
        &self.pages[page_no][page_off..page_off + len]
    }

    #[inline]
    pub(super) fn get_str(&self, span: u64) -> &str {
        let bytes = self.get_bytes(span);
        // SAFETY: `Utf8Arena` invariant guarantees every span points to UTF-8
        // validated bytes inside an immutable page slice.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    }
}

/// Deduplicated string interning table mapping UTF-8 strings to dense `u32` IDs
/// backed by a zero-recheck [`Utf8Arena`].
#[derive(Default)]
pub(super) struct StringPool {
    arena: Utf8Arena,
    spans: Vec<u64>,
    table: HashTable<u32>,
    hasher: foldhash::fast::RandomState,
}

impl StringPool {
    pub(super) fn with_capacity(n: usize) -> Self {
        Self {
            arena: Utf8Arena::default(),
            spans: Vec::with_capacity(n),
            table: HashTable::with_capacity(n),
            hasher: foldhash::fast::RandomState::default(),
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.spans.len()
    }

    #[inline]
    pub(super) fn get_bytes(&self, id: u32) -> &[u8] {
        self.arena.get_bytes(self.spans[id as usize])
    }

    #[inline]
    pub(super) fn get_str(&self, id: u32) -> &str {
        self.arena.get_str(self.spans[id as usize])
    }

    #[inline]
    pub(super) fn get(&self, s: &str) -> Option<u32> {
        self.get_by_bytes(s.as_bytes())
    }

    #[inline]
    pub(super) fn get_by_bytes(&self, bytes: &[u8]) -> Option<u32> {
        let hash = self.hasher.hash_one(bytes);
        let arena = &self.arena;
        let spans = &self.spans;
        self.table
            .find(hash, |&id| arena.get_bytes(spans[id as usize]) == bytes)
            .copied()
    }

    /// Intern raw label bytes. Already-interned values avoid UTF-8 validation;
    /// newly observed bytes are validated once via `std::str::from_utf8` before
    /// entering [`Utf8Arena`]. Returns `(id, is_new)`.
    #[inline]
    pub(super) fn intern_bytes(&mut self, bytes: &[u8]) -> Result<(u32, bool)> {
        let hash = self.hasher.hash_one(bytes);
        let arena = &self.arena;
        let spans = &self.spans;
        if let Some(&id) = self
            .table
            .find(hash, |&id| arena.get_bytes(spans[id as usize]) == bytes)
        {
            return Ok((id, false));
        }
        ensure!(
            bytes.len() <= u16::MAX as usize,
            "label string exceeds 65535 bytes"
        );
        let s = std::str::from_utf8(bytes)?;
        let id = self.spans.len() as u32;
        let span = self.arena.push_str(s);
        self.spans.push(span);
        let arena = &self.arena;
        let spans = &self.spans;
        let hasher = &self.hasher;
        self.table.insert_unique(hash, id, |&existing| {
            hasher.hash_one(arena.get_bytes(spans[existing as usize]))
        });
        Ok((id, true))
    }

    /// Serialize `0..count` strings into packed `u16` LE lengths and raw concatenated bytes.
    pub(super) fn serialize_snapshot(&self, count: usize) -> (Vec<u8>, Vec<u8>) {
        let total_bytes: usize = self.spans[..count]
            .iter()
            .map(|&s| (s & 0xFFFF) as usize)
            .sum();
        let mut lens = Vec::with_capacity(count * 2);
        let mut raw = Vec::with_capacity(total_bytes);
        for &span in &self.spans[..count] {
            let len = (span & 0xFFFF) as u16;
            lens.extend_from_slice(&len.to_le_bytes());
            raw.extend_from_slice(self.arena.get_bytes(span));
        }
        (lens, raw)
    }

    /// Reconstruct a `StringPool` from snapshot `u16` LE lengths + raw bytes, validating
    /// UTF-8 in parallel across string-aligned page chunks and hashing in parallel.
    pub(super) fn from_snapshot_bytes(lens_bytes: &[u8], raw: &[u8]) -> Result<Self> {
        ensure!(
            lens_bytes.len().is_multiple_of(2),
            "odd snapshot length table"
        );
        let count = lens_bytes.len() / 2;
        ensure!(count <= u32::MAX as usize, "snapshot string count overflow");
        let mut pages: Vec<Vec<u8>> = Vec::new();
        let mut spans: Vec<u64> = Vec::with_capacity(count);
        let mut page_ranges: Vec<(usize, usize)> = Vec::new();
        let mut raw_pos = 0usize;
        let mut page_start = 0usize;
        let mut page_len = 0usize;

        // Pass 1: Partition `raw` into `ARENA_PAGE`-bounded ranges without splitting any string,
        // verify every non-empty string starts on a UTF-8 char boundary (non-continuation byte),
        // and compute exact `spans` in one linear scan. Together with Pass 2's per-page
        // `std::str::from_utf8`, this proves every individual span is valid UTF-8.
        for chunk in lens_bytes.as_chunks::<2>().0 {
            let len = u16::from_le_bytes(*chunk) as usize;
            let next_pos = raw_pos
                .checked_add(len)
                .ok_or_else(|| anyhow::anyhow!("snapshot string offset overflow"))?;
            ensure!(next_pos <= raw.len(), "snapshot string extends past raw");
            if len > 0 {
                ensure!(
                    (raw[raw_pos] & 0xC0) != 0x80,
                    "snapshot string starts mid-UTF-8 codepoint"
                );
            }
            if page_len > 0 && page_len + len > ARENA_PAGE {
                page_ranges.push((page_start, raw_pos));
                page_start = raw_pos;
                page_len = 0;
            }
            let page_no = page_ranges.len();
            let offset = (page_no << ARENA_PAGE_SHIFT) | page_len;
            spans.push(((offset as u64) << 16) | (len as u64));
            page_len += len;
            raw_pos = next_pos;
        }
        ensure!(raw_pos == raw.len(), "trailing bytes in string pool");
        if count > 0 {
            page_ranges.push((page_start, raw_pos));
        }

        // Pass 2: Validate UTF-8 in parallel across string-aligned page ranges (soundness
        // guarantee even for untrusted snapshot bytes) and materialize arena pages.
        if page_ranges.len() >= 2 {
            pages = page_ranges
                .par_iter()
                .map(|&(a, b)| -> Result<Vec<u8>> {
                    let slice = &raw[a..b];
                    std::str::from_utf8(slice)?;
                    let mut p = Vec::with_capacity(ARENA_PAGE);
                    p.extend_from_slice(slice);
                    Ok(p)
                })
                .collect::<Result<Vec<_>>>()?;
        } else {
            for &(a, b) in &page_ranges {
                let slice = &raw[a..b];
                std::str::from_utf8(slice)?;
                let mut p = Vec::with_capacity(ARENA_PAGE.max(slice.len()));
                p.extend_from_slice(slice);
                pages.push(p);
            }
        }

        let arena = Utf8Arena { pages };
        let hasher = foldhash::fast::RandomState::default();
        let mut table = HashTable::with_capacity(count);
        if count >= 4_096 {
            // Parallel hash computation across all CPU cores, then duplicate-checked insertion.
            let hashes: Vec<u64> = (0..count)
                .into_par_iter()
                .map(|i| hasher.hash_one(arena.get_bytes(spans[i])))
                .collect();
            for (i, &h) in hashes.iter().enumerate() {
                let bytes = arena.get_bytes(spans[i]);
                match table.entry(
                    h,
                    |&e| arena.get_bytes(spans[e as usize]) == bytes,
                    |&e| hashes[e as usize],
                ) {
                    Entry::Occupied(_) => bail!("duplicate string in snapshot"),
                    Entry::Vacant(slot) => {
                        slot.insert(i as u32);
                    }
                }
            }
        } else {
            for (i, &sp) in spans.iter().enumerate() {
                let bytes = arena.get_bytes(sp);
                let h = hasher.hash_one(bytes);
                match table.entry(
                    h,
                    |&e| arena.get_bytes(spans[e as usize]) == bytes,
                    |&e| hasher.hash_one(arena.get_bytes(spans[e as usize])),
                ) {
                    Entry::Occupied(_) => bail!("duplicate string in snapshot"),
                    Entry::Vacant(slot) => {
                        slot.insert(i as u32);
                    }
                }
            }
        }
        Ok(Self {
            arena,
            spans,
            table,
            hasher,
        })
    }
}
