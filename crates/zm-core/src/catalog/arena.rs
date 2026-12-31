//! Zero-recheck UTF-8 paged byte arena and global deduplicated string pool.
//!
//! Every string inserted into [`Utf8Arena`] is validated as UTF-8 at most once
//! upon insertion. Read paths return `&str` without repeating `std::str::from_utf8`
//! validation across millions of label values.
use anyhow::{Result, ensure};
use hashbrown::HashTable;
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
/// The sole mutating operation [`Self::push_str`] accepts `&str` (guaranteed
/// valid UTF-8 by Rust's type system). Existing pages are never mutated,
/// truncated, or reallocated past `ARENA_PAGE`, and every returned span
/// `(offset << 16) | len` addresses the exact bytes of one previously inserted
/// `&str` inside a single page. Therefore [`Self::get_str`] can soundly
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
        // SAFETY: `Utf8Arena` invariant guarantees every span was created by
        // `push_str(&mut self, s: &str)` and pages are strictly append-only.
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
}
