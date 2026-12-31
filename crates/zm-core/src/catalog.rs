use anyhow::{Result, ensure};
use hashbrown::{HashMap, HashTable, hash_table::Entry};
use rayon::prelude::*;
use regex::Regex;
use roaring::RoaringBitmap;
use serde::Deserialize;
use smallvec::SmallVec;
use std::{borrow::Cow, collections::BTreeMap, hash::BuildHasher, ops::ControlFlow, sync::Arc};

use crate::model::{self, Metadata, SeriesId, fingerprint};

mod index;
mod values;
pub use index::IndexImage;
use values::Values;

const ARENA_PAGE: usize = 4 * 1024 * 1024;
const SMALL_IDS: usize = 128;
pub const ID_SHARDS: usize = 64;
const MAX_INTERNED_PAIRS: usize = 262_144;
const MAX_INTERNED_ENTRY_LEN: usize = 256;

/// Stack-allocated canonical series key buffer (zero heap allocation for keys <= 256 bytes).
pub type KeyBytes = SmallVec<[u8; 256]>;

#[inline]
pub fn id_shard_index(hash: u64) -> usize {
    (hash >> 58) as usize
}

/// Bounded interning table for canonical `[u16 klen][u16 vlen][k][v]` label entries.
/// Compresses typical 10M-series catalogs ~10-14x in RAM while bounding worst-case Churn overhead.
#[derive(Default)]
struct PairTable {
    bytes: Vec<u8>,
    spans: Vec<u64>,
    map: HashTable<u32>,
    hasher: foldhash::fast::RandomState,
    capped: bool,
}

impl PairTable {
    #[inline]
    fn get(&self, id: u32) -> &[u8] {
        let span = self.spans[id as usize];
        let off = (span >> 16) as usize;
        let len = (span & 0xFFFF) as usize;
        &self.bytes[off..off + len]
    }

    #[inline]
    fn intern(&mut self, entry: &[u8]) -> Option<u32> {
        if entry.len() > MAX_INTERNED_ENTRY_LEN {
            return None;
        }
        let hash = self.hasher.hash_one(entry);
        let bytes = &self.bytes;
        let spans = &self.spans;
        let hasher = &self.hasher;
        let slice_of = |id: u32| -> &[u8] {
            let span = spans[id as usize];
            &bytes[(span >> 16) as usize..((span >> 16) as usize) + (span & 0xFFFF) as usize]
        };
        if let Some(&id) = self.map.find(hash, |&id| slice_of(id) == entry) {
            return Some(id);
        }
        if self.spans.len() >= MAX_INTERNED_PAIRS {
            self.capped = true;
            return None;
        }
        let id = self.spans.len() as u32;
        let off = self.bytes.len();
        self.bytes.extend_from_slice(entry);
        self.spans.push(((off as u64) << 16) | (entry.len() as u64));
        let bytes = &self.bytes;
        let spans = &self.spans;
        self.map.insert_unique(hash, id, |&existing| {
            let span = spans[existing as usize];
            let s =
                &bytes[(span >> 16) as usize..((span >> 16) as usize) + (span & 0xFFFF) as usize];
            hasher.hash_one(s)
        });
        Some(id)
    }
}

struct Keys {
    pages: Vec<Vec<u8>>,
    spans: Vec<u64>,
    pairs: PairTable,
    prev_ids: [u32; 8],
    scratch: Vec<u8>,
}

impl Default for Keys {
    fn default() -> Self {
        Self {
            pages: Vec::new(),
            spans: Vec::new(),
            pairs: PairTable::default(),
            prev_ids: [u32::MAX; 8],
            scratch: Vec::new(),
        }
    }
}

impl Keys {
    fn push(&mut self, key: &[u8]) {
        self.scratch.clear();
        let mut pos = 0usize;
        let mut idx = 0usize;
        while pos < key.len() {
            let klen = u16::from_le_bytes([key[pos], key[pos + 1]]) as usize;
            let vlen = u16::from_le_bytes([key[pos + 2], key[pos + 3]]) as usize;
            let entry_len = 4 + klen + vlen;
            let entry = &key[pos..pos + entry_len];
            pos += entry_len;
            // Fast path: consecutive scraped series typically share 80%+ of their labels.
            let pid = if idx < 8
                && self.prev_ids[idx] != u32::MAX
                && self.pairs.get(self.prev_ids[idx]) == entry
            {
                Some(self.prev_ids[idx])
            } else {
                let p = self.pairs.intern(entry);
                if idx < 8 {
                    self.prev_ids[idx] = p.unwrap_or(u32::MAX);
                }
                p
            };
            idx += 1;
            match pid {
                Some(id) if id < 128 => self.scratch.push(id as u8),
                Some(id) if id < 128 + 16_384 => {
                    let v = id - 128;
                    self.scratch.push(0x80 | ((v >> 8) as u8));
                    self.scratch.push(v as u8);
                }
                Some(id) => {
                    let v = id - (128 + 16_384);
                    self.scratch.push(0xC0 + ((v >> 16) as u8));
                    self.scratch.push((v >> 8) as u8);
                    self.scratch.push(v as u8);
                }
                None => {
                    self.scratch.push(0xFF);
                    self.scratch.extend_from_slice(entry);
                }
            }
        }
        let enc_len = self.scratch.len();
        if self
            .pages
            .last()
            .is_none_or(|p| p.len() + enc_len > ARENA_PAGE)
        {
            self.pages.push(Vec::with_capacity(ARENA_PAGE));
        }
        let page_no = self.pages.len() - 1;
        let page = self.pages.last_mut().unwrap();
        let offset = page_no * ARENA_PAGE + page.len();
        self.spans.push(((offset as u64) << 20) | (enc_len as u64));
        page.extend_from_slice(&self.scratch);
    }

    #[inline]
    fn encoded(&self, id: SeriesId) -> &[u8] {
        let span = self.spans[id as usize];
        let offset = (span >> 20) as usize;
        let len = (span & 0xF_FFFF) as usize;
        &self.pages[offset / ARENA_PAGE][offset % ARENA_PAGE..][..len]
    }

    #[inline]
    fn next_entry<'a>(&'a self, enc: &'a [u8], i: &mut usize) -> &'a [u8] {
        let b0 = enc[*i];
        if b0 < 0x80 {
            *i += 1;
            self.pairs.get(b0 as u32)
        } else if b0 < 0xC0 {
            let pid = 128 + ((((b0 & 0x3F) as u32) << 8) | enc[*i + 1] as u32);
            *i += 2;
            self.pairs.get(pid)
        } else if b0 < 0xFF {
            let pid = (128 + 16_384)
                + ((((b0 - 0xC0) as u32) << 16)
                    | ((enc[*i + 1] as u32) << 8)
                    | (enc[*i + 2] as u32));
            *i += 3;
            self.pairs.get(pid)
        } else {
            let klen = u16::from_le_bytes([enc[*i + 1], enc[*i + 2]]) as usize;
            let vlen = u16::from_le_bytes([enc[*i + 3], enc[*i + 4]]) as usize;
            let len = 4 + klen + vlen;
            let slice = &enc[*i + 1..*i + 1 + len];
            *i += 1 + len;
            slice
        }
    }

    #[inline]
    fn equals(&self, id: SeriesId, mut raw: &[u8]) -> bool {
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let entry = self.next_entry(enc, &mut i);
            if !raw.starts_with(entry) {
                return false;
            }
            raw = &raw[entry.len()..];
        }
        raw.is_empty()
    }

    #[inline]
    fn equals_id(&self, a: SeriesId, b: SeriesId) -> bool {
        let ea = self.encoded(a);
        let eb = self.encoded(b);
        if ea == eb {
            return true;
        }
        if !self.pairs.capped {
            return false;
        }
        let mut raw = self.decode_small(b);
        let _ = &mut raw;
        self.equals(a, &raw)
    }

    #[inline]
    fn decode_into(&self, id: SeriesId, out: &mut Vec<u8>) {
        out.clear();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            out.extend_from_slice(self.next_entry(enc, &mut i));
        }
    }

    #[inline]
    fn decode_small(&self, id: SeriesId) -> KeyBytes {
        let mut out = KeyBytes::new();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            out.extend_from_slice(self.next_entry(enc, &mut i));
        }
        out
    }

    #[inline]
    fn fingerprint(&self, id: SeriesId) -> u64 {
        let buf = self.decode_small(id);
        fingerprint(&buf)
    }

    #[inline]
    pub(super) fn label(&self, id: SeriesId, name: &str) -> &str {
        let target = name.as_bytes();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let entry = self.next_entry(enc, &mut i);
            let klen = u16::from_le_bytes([entry[0], entry[1]]) as usize;
            let k = &entry[4..4 + klen];
            match k.cmp(target) {
                std::cmp::Ordering::Equal => {
                    let vlen = u16::from_le_bytes([entry[2], entry[3]]) as usize;
                    return std::str::from_utf8(&entry[4 + klen..4 + klen + vlen])
                        .expect("validated label value");
                }
                std::cmp::Ordering::Greater => break,
                std::cmp::Ordering::Less => {}
            }
        }
        ""
    }

    #[inline]
    fn for_each_label<'a>(&'a self, id: SeriesId, mut f: impl FnMut(&'a str, &'a str)) {
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let entry = self.next_entry(enc, &mut i);
            let klen = u16::from_le_bytes([entry[0], entry[1]]) as usize;
            let vlen = u16::from_le_bytes([entry[2], entry[3]]) as usize;
            let k = std::str::from_utf8(&entry[4..4 + klen]).expect("validated label name");
            let v = std::str::from_utf8(&entry[4 + klen..4 + klen + vlen])
                .expect("validated label value");
            f(k, v);
        }
    }
}

#[derive(Clone)]
pub enum Postings {
    One(SeriesId),
    Small(Vec<SeriesId>),
    Large(Box<RoaringBitmap>),
}

impl Postings {
    fn push(&mut self, id: SeriesId) {
        match self {
            Self::One(prev) => *self = Self::Small(vec![*prev, id]),
            Self::Small(v) if v.len() < SMALL_IDS => v.push(id),
            Self::Small(v) => {
                v.push(id);
                *self = Self::Large(Box::new(
                    RoaringBitmap::from_sorted_iter(v.iter().copied()).unwrap(),
                ));
            }
            Self::Large(v) => {
                v.try_push(id).expect("sorted series IDs");
            }
        }
    }
    pub fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Small(v) => v.len(),
            Self::Large(b) => b.len() as usize,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn contains(&self, id: SeriesId) -> bool {
        match self {
            Self::One(v) => *v == id,
            Self::Small(v) => v.binary_search(&id).is_ok(),
            Self::Large(b) => b.contains(id),
        }
    }
    /// O(1) inline-first intersection check using `Value`'s inline `first` SeriesId before
    /// chasing `many: Option<&Postings>`.
    #[inline]
    pub fn value_intersects_bitmap(
        first: SeriesId,
        many: Option<&Self>,
        bitmap: &RoaringBitmap,
        visible: usize,
    ) -> bool {
        if visible == 0 || (first as usize) >= visible || bitmap.is_empty() {
            return false;
        }
        if bitmap.contains(first) {
            return true;
        }
        many.is_some_and(|p| p.intersects_bitmap(bitmap, visible))
    }

    /// True if at least one ID `< visible` belongs to both `self` and `bitmap`.
    /// Uses O(1) lookup for singletons and compressed Roaring block checks for large sets.
    pub fn intersects_bitmap(&self, bitmap: &RoaringBitmap, visible: usize) -> bool {
        if bitmap.is_empty() || visible == 0 {
            return false;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => *id <= max_id && bitmap.contains(*id),
            Self::Small(v) => v
                .iter()
                .copied()
                .take_while(|&id| id <= max_id)
                .any(|id| bitmap.contains(id)),
            Self::Large(b) => {
                if b.max().is_none_or(|m| m <= max_id) {
                    !b.is_disjoint(bitmap)
                } else {
                    // Only rare when new series registered after snapshot visible limit.
                    for id in b.iter() {
                        if id > max_id {
                            break;
                        }
                        if bitmap.contains(id) {
                            return true;
                        }
                    }
                    false
                }
            }
        }
    }
    /// Return the smallest ID `< visible` belonging to both `self` and `mask` without
    /// materializing the full intersection. Iterates the smaller set for O(1) early exit.
    pub fn first_masked(&self, mask: &RoaringBitmap, visible: usize) -> Option<SeriesId> {
        if mask.is_empty() || visible == 0 {
            return None;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => (*id <= max_id && mask.contains(*id)).then_some(*id),
            Self::Small(v) => v
                .iter()
                .copied()
                .take_while(|&id| id <= max_id)
                .find(|id| mask.contains(*id)),
            Self::Large(b) => {
                if b.len() <= mask.len() {
                    b.iter()
                        .take_while(|&id| id <= max_id)
                        .find(|id| mask.contains(*id))
                } else {
                    mask.iter()
                        .take_while(|&id| id <= max_id)
                        .find(|id| b.contains(*id))
                }
            }
        }
    }
    /// Append all IDs `< visible` that also belong to `mask` into `out`.
    pub fn collect_masked(&self, mask: &RoaringBitmap, visible: usize, out: &mut Vec<SeriesId>) {
        if mask.is_empty() || visible == 0 {
            return;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        match self {
            Self::One(id) => {
                if *id <= max_id && mask.contains(*id) {
                    out.push(*id);
                }
            }
            Self::Small(v) => {
                for &id in v {
                    if id > max_id {
                        break;
                    }
                    if mask.contains(id) {
                        out.push(id);
                    }
                }
            }
            Self::Large(b) => {
                for id in b.as_ref() & mask {
                    if id > max_id {
                        break;
                    }
                    out.push(id);
                }
            }
        }
    }
    fn union(mut sets: Vec<Cow<'_, Self>>) -> Cow<'_, Self> {
        if sets.len() == 1 {
            return sets.pop().unwrap();
        }
        let mut bits = RoaringBitmap::new();
        for p in sets {
            match p.as_ref() {
                Self::Large(b) => bits |= b.as_ref(),
                _ => bits.extend(p.iter()),
            }
        }
        Cow::Owned(Self::Large(Box::new(bits)))
    }
    pub fn iter(&self) -> Box<dyn Iterator<Item = SeriesId> + '_> {
        match self {
            Self::One(id) => Box::new(std::iter::once(*id)),
            Self::Small(v) => Box::new(v.iter().copied()),
            Self::Large(b) => Box::new(b.iter()),
        }
    }
}

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub struct Matcher {
    pub name: String,
    pub op: u8,
    pub value: String,
}

#[derive(Clone, Debug)]
pub struct Filter {
    pub matcher: Matcher,
    re: Option<Arc<Regex>>,
}

impl Matcher {
    pub fn compile(self) -> Result<Filter> {
        ensure!(self.op <= 3 && !self.name.is_empty(), "invalid matcher");
        let re = (self.op >= 2)
            .then(|| Regex::new(&format!(r"^(?s:{})$", self.value)))
            .transpose()?
            .map(Arc::new);
        Ok(Filter { matcher: self, re })
    }
}

impl Filter {
    pub fn matches(&self, v: &str) -> bool {
        let eq = match &self.re {
            None => self.matcher.value == v,
            Some(re) => re.is_match(v),
        };
        eq ^ (self.matcher.op & 1 != 0)
    }
}

type Inverted = BTreeMap<Box<str>, Values>;

pub struct Catalog {
    keys: Keys,
    ids: Box<[HashTable<SeriesId>; ID_SHARDS]>,
    postings: Inverted,
    key_crc: crc32fast::Hasher,
    indexed_on_open: usize,
    index_attempt: std::sync::atomic::AtomicUsize,
    pub metadata: BTreeMap<String, Metadata>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self::with_capacity(0)
    }
}

impl Catalog {
    pub fn with_capacity(n: usize) -> Self {
        let per_shard = if n == 0 {
            0
        } else {
            (n / ID_SHARDS) + (n / (ID_SHARDS * 8)).max(16)
        };
        let ids: Vec<HashTable<SeriesId>> = (0..ID_SHARDS)
            .map(|_| HashTable::with_capacity(per_shard))
            .collect();
        let ids: Box<[HashTable<SeriesId>; ID_SHARDS]> = ids
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("exact shard count"));
        Self {
            keys: Keys {
                spans: Vec::with_capacity(n),
                ..Default::default()
            },
            ids,
            postings: Inverted::new(),
            key_crc: crc32fast::Hasher::new(),
            indexed_on_open: 0,
            index_attempt: std::sync::atomic::AtomicUsize::new(0),
            metadata: BTreeMap::new(),
        }
    }
    pub fn len(&self) -> usize {
        self.keys.spans.len()
    }
    pub fn is_empty(&self) -> bool {
        self.keys.spans.is_empty()
    }
    #[inline]
    pub fn find(&self, hash: u64, key: &[u8]) -> Option<SeriesId> {
        self.ids[id_shard_index(hash)]
            .find(hash, |id| self.keys.equals(*id, key))
            .copied()
    }
    #[inline]
    pub fn key_equals(&self, id: SeriesId, raw: &[u8]) -> bool {
        self.keys.equals(id, raw)
    }
    #[inline]
    pub fn key(&self, id: SeriesId) -> KeyBytes {
        self.keys.decode_small(id)
    }
    #[inline]
    pub fn key_into(&self, id: SeriesId, out: &mut Vec<u8>) {
        self.keys.decode_into(id, out);
    }
    #[inline]
    pub fn label(&self, id: SeriesId, name: &str) -> &str {
        self.keys.label(id, name)
    }
    /// Project label entries directly from the compact interned representation without
    /// reconstructing or reparsing dropped labels. Returns the full canonical key byte length.
    #[inline]
    pub fn project_key(
        &self,
        id: SeriesId,
        grouping: Option<&[String]>,
        without: bool,
        plain: bool,
        drop_name: bool,
        out: &mut Vec<u8>,
    ) -> Result<usize> {
        out.clear();
        let mut orig_len = 0usize;
        let enc = self.keys.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let entry = self.keys.next_entry(enc, &mut i);
            orig_len += entry.len();
            let klen = u16::from_le_bytes([entry[0], entry[1]]) as usize;
            let k = &entry[4..4 + klen];
            ensure!(k != b"__type__" && k != b"__unit__", "metadata labels");
            let is_name = k == model::NAME.as_bytes();
            let dropped = is_name && drop_name;
            let keep = if plain {
                true
            } else {
                let member = grouping.is_some_and(|g| g.iter().any(|s| s.as_bytes() == k));
                if without { !is_name && !member } else { member }
            };
            if keep && !dropped {
                out.extend_from_slice(entry);
            }
        }
        Ok(orig_len)
    }

    pub fn insert(&mut self, hash: u64, key: &[u8]) -> Result<SeriesId> {
        let id = self.register(hash, key)?;
        self.index_key(id);
        Ok(id)
    }
    pub fn register(&mut self, hash: u64, key: &[u8]) -> Result<SeriesId> {
        ensure!(self.len() < model::MAX_SERIES, "series id limit reached");
        let id = self.len() as SeriesId;
        self.key_crc.update(&(key.len() as u16).to_le_bytes());
        self.key_crc.update(key);
        self.keys.push(key);
        let keys = &self.keys;
        self.ids[id_shard_index(hash)].insert_unique(hash, id, |id| keys.fingerprint(*id));
        Ok(id)
    }
    /// Append a validated recovered key into the arena without probing `ids` yet.
    /// Caller must update `key_crc` and finalize with `populate_recovered_ids`.
    pub fn append_recovered_key(&mut self, key: &[u8]) -> Result<SeriesId> {
        ensure!(self.len() < model::MAX_SERIES, "series id limit reached");
        let id = self.len() as SeriesId;
        self.keys.push(key);
        Ok(id)
    }
    pub fn update_key_crc_for(&mut self, key: &[u8]) {
        self.key_crc.update(&(key.len() as u16).to_le_bytes());
        self.key_crc.update(key);
    }
    pub fn combine_key_crc(&mut self, other: &crc32fast::Hasher) {
        self.key_crc.combine(other);
    }
    /// Populate and duplicate-check all 64 hash shards in parallel after loading keys.
    /// Optionally overlaps restoring a verified `IndexImage` snapshot (`postings.idx`)
    /// on the same immutable `Keys` arena.
    pub fn populate_recovered_ids_with_index(
        &mut self,
        shard_entries: Vec<Vec<(u64, SeriesId)>>,
        saved: Option<(IndexImage, u32)>,
    ) -> Result<()> {
        ensure!(shard_entries.len() == ID_SHARDS, "invalid shard count");
        let keys = &self.keys;
        let ids = &mut self.ids;
        let (ids_res, index_res) = rayon::join(
            || {
                ids.par_iter_mut()
                    .zip(shard_entries.into_par_iter())
                    .try_for_each(|(table, entries)| -> Result<()> {
                        if entries.len() > table.capacity() {
                            table.reserve(entries.len() - table.len(), |&existing| {
                                keys.fingerprint(existing)
                            });
                        }
                        for (hash, id) in entries {
                            match table.entry(
                                hash,
                                |&existing| keys.equals_id(existing, id),
                                |&existing| keys.fingerprint(existing),
                            ) {
                                Entry::Occupied(_) => anyhow::bail!("duplicate series definition"),
                                Entry::Vacant(slot) => {
                                    slot.insert(id);
                                }
                            }
                        }
                        Ok(())
                    })
            },
            || {
                saved.map(|(image, prefix_crc)| {
                    let through = image.through;
                    (through, image.decode_prefix(keys, prefix_crc))
                })
            },
        );
        ids_res?;
        if let Some((through, res)) = index_res {
            match res {
                Ok(postings) => {
                    self.postings = postings;
                    self.indexed_on_open = through;
                    self.index_attempt
                        .store(through, std::sync::atomic::Ordering::Relaxed);
                }
                Err(e) => tracing::warn!(%e, "will rebuild inverted index"),
            }
        }
        Ok(())
    }
    pub fn key_crc_digest(&self) -> u32 {
        self.key_crc.clone().finalize()
    }
    fn index_key(&mut self, id: SeriesId) {
        let keys = &self.keys;
        let postings = &mut self.postings;
        keys.for_each_label(id, |k, v| {
            if !postings.contains_key(k) {
                postings.insert(k.into(), Values::default());
            }
            postings.get_mut(k).unwrap().push(id, v);
        });
    }

    pub fn matching(&self, filters: &[Filter], visible: usize) -> Vec<SeriesId> {
        let matchers: Vec<_> = filters.iter().map(|f| f.matcher.clone()).collect();
        self.matching_with(&matchers, visible, |i, s| filters[i].matches(s))
    }

    pub fn matching_with(
        &self,
        filters: &[Matcher],
        visible: usize,
        regex_matches: impl FnMut(usize, &str) -> bool,
    ) -> Vec<SeriesId> {
        self.try_matching(filters, visible, usize::MAX, regex_matches, || Ok(()))
            .expect("unlimited selection")
    }

    /// Intersect positive postings starting with the smallest one. A predicate
    /// matching the empty string excludes only the stored values it rejects,
    /// so a series missing that label is still visible.
    pub fn try_matching(
        &self,
        filters: &[Matcher],
        visible: usize,
        limit: usize,
        mut regex_matches: impl FnMut(usize, &str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<SeriesId>> {
        let visible = visible.min(self.len());
        let mut include = Vec::new();
        let mut exclude = Vec::new();
        let mut bound = visible;
        let mut residual = Vec::new();
        check()?;
        for m in filters.iter().filter(|m| m.op <= 1 && !m.value.is_empty()) {
            let p = self
                .postings
                .get(m.name.as_str())
                .and_then(|index| index.get(m.value.as_str()));
            match (p, m.op) {
                (None, 0) => return Ok(Vec::new()),
                (Some(set), 0) => {
                    bound = bound.min(set.len());
                    include.push(set);
                }
                (Some(set), _) => exclude.push(set),
                _ => {}
            }
        }
        for (i, m) in filters.iter().enumerate() {
            if m.op <= 1 && !m.value.is_empty() {
                continue;
            }
            check()?;
            let mut matches = |v: &str| match m.op {
                0 => v.is_empty(),
                1 => !v.is_empty(),
                _ => regex_matches(i, v),
            };
            let default = matches("");
            let Some(index) = self.postings.get(m.name.as_str()) else {
                if !default {
                    return Ok(Vec::new());
                }
                continue;
            };
            // Avoid a full tag dictionary scan for a small equality lookup.
            if index.len() > (bound / 4).clamp(1, 65_536) {
                residual.push((i, m, HashMap::<&str, bool>::new()));
                continue;
            }
            let mut sets = Vec::new();
            let mut count = 0;
            for (j, (v, set)) in index.iter().enumerate() {
                if j % 512 == 0 {
                    check()?;
                }
                if matches(v) != default {
                    count += set.len();
                    sets.push(set);
                }
            }
            if count == 0 {
                if !default {
                    return Ok(Vec::new());
                }
            } else if sets.len() > 1 && count > bound.saturating_mul(4) {
                residual.push((i, m, HashMap::new()));
            } else if default {
                exclude.push(Postings::union(sets));
            } else {
                bound = bound.min(count);
                include.push(Postings::union(sets));
            }
        }
        include.sort_unstable_by_key(|set| set.len());
        // Wide predicates can intersect compressed containers once instead
        // of probing every other posting for each candidate. Keep narrow
        // lookups and low selection limits lazy.
        if bound.min(limit) >= 2048
            && let Some((first, others)) = include.split_first_mut()
            && (!others.is_empty()
                || exclude
                    .iter()
                    .any(|p| matches!(p.as_ref(), Postings::Large(_))))
        {
            // At this cardinality every positive list is a bitmap.
            let Postings::Large(bits) = first.to_mut() else {
                unreachable!()
            };
            for p in others {
                check()?;
                let Postings::Large(set) = p.as_ref() else {
                    unreachable!()
                };
                *bits.as_mut() &= set.as_ref();
            }
            for p in &exclude {
                if let Postings::Large(set) = p.as_ref() {
                    check()?;
                    *bits.as_mut() -= set.as_ref();
                }
            }
            bound = bound.min(bits.len() as usize);
            include.truncate(1);
            exclude.retain(|p| !matches!(p.as_ref(), Postings::Large(_)));
        }
        let mut intersection;
        let mut used = 1;
        let candidates: Box<dyn Iterator<Item = SeriesId> + '_> = if bound.min(limit) >= 16
            && let [first, second, ..] = include.as_slice()
            && let (Postings::Small(a), Postings::Small(b)) = (first.as_ref(), second.as_ref())
        {
            intersection = [0; SMALL_IDS];
            let n = crate::kernel::postings::intersect(a, b, &mut intersection);
            bound = bound.min(n);
            used = 2;
            Box::new(intersection[..n].iter().copied())
        } else if let Some(p) = include.first() {
            p.iter()
        } else {
            Box::new(0..visible as SeriesId)
        };
        let mut ids = Vec::with_capacity(bound.min(limit).min(128_000));
        for (j, id) in candidates
            .take_while(|&id| (id as usize) < visible)
            .enumerate()
        {
            if j % 4096 == 0 {
                check()?;
            }
            if include.iter().skip(used).any(|set| !set.contains(id))
                || exclude.iter().any(|set| set.contains(id))
            {
                continue;
            }
            if residual.iter_mut().all(|(i, m, cache)| {
                let value = self.label(id, &m.name);
                match m.op {
                    0 => value.is_empty(),
                    1 => !value.is_empty(),
                    _ => {
                        if let Some(&result) = cache.get(value) {
                            return result;
                        }
                        let result = regex_matches(*i, value);
                        if cache.len() < 8192 {
                            cache.insert(value, result);
                        }
                        result
                    }
                }
            }) {
                ensure!(
                    ids.len() < limit,
                    crate::model::SelectionLimit::Series(limit)
                );
                ids.push(id);
            }
        }
        Ok(ids)
    }

    pub fn label_stats(&self) -> Vec<(&str, usize)> {
        let mut counts: Vec<_> = self
            .postings
            .iter()
            .map(|(k, m)| (k.as_ref(), m.len()))
            .collect();
        counts.sort_unstable_by_key(|x| std::cmp::Reverse(x.1));
        counts
    }
    pub fn label_names(&self) -> impl Iterator<Item = &str> {
        self.postings.keys().map(Box::as_ref)
    }
    pub fn label_name_count(&self) -> usize {
        self.postings.len()
    }
    pub fn label_value_count(&self, name: &str) -> usize {
        self.postings.get(name).map_or(0, Values::len)
    }
    pub fn for_each_label_value(
        &self,
        name: &str,
        mut f: impl FnMut(&str, Cow<'_, Postings>) -> Result<()>,
    ) -> Result<()> {
        if let Some(values) = self.postings.get(name) {
            for (val, postings) in values.iter() {
                f(val, postings)?;
            }
        }
        Ok(())
    }
    pub fn try_for_each_label_value<'a, B>(
        &'a self,
        name: &str,
        mut f: impl FnMut(&'a str, SeriesId, Option<&'a Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        if let Some(values) = self.postings.get(name) {
            for (val, first, many) in values.iter_raw() {
                if let ControlFlow::Break(b) = f(val, first, many)? {
                    return Ok(ControlFlow::Break(b));
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }
    /// Short-circuiting label posting scan that skips UTF-8 decoding of value bytes.
    pub fn try_for_each_label_posting<'a, B>(
        &'a self,
        name: &str,
        mut f: impl FnMut(SeriesId, Option<&'a Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        if let Some(values) = self.postings.get(name) {
            for (first, many) in values.iter_postings_raw() {
                if let ControlFlow::Break(b) = f(first, many)? {
                    return Ok(ControlFlow::Break(b));
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }
    pub fn label_postings(&self, name: &str, value: &str) -> Option<Cow<'_, Postings>> {
        self.postings.get(name).and_then(|values| values.get(value))
    }
    pub fn metric_names(&self) -> impl Iterator<Item = &str> {
        self.postings
            .get(model::NAME)
            .into_iter()
            .flat_map(|m| m.iter().map(|(value, _)| value))
    }
    pub fn has_metric_before(&self, name: &str, visible: usize) -> bool {
        self.postings
            .get(model::NAME)
            .and_then(|m| m.get(name))
            .and_then(|set| set.iter().next())
            .is_some_and(|id| (id as usize) < visible)
    }
    pub fn label_pairs(&self) -> usize {
        self.postings.values().map(|m| m.len()).sum()
    }
    pub fn top_metrics(&self, n: usize) -> Vec<(&str, usize)> {
        let mut metrics: Vec<_> = self
            .postings
            .get(model::NAME)
            .into_iter()
            .flat_map(|values| values.iter())
            .map(|(k, p)| (k, p.len()))
            .collect();
        metrics.sort_unstable_by_key(|x| std::cmp::Reverse(x.1));
        metrics.truncate(n);
        metrics
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn restored_label_values_survive_page_boundaries_and_posting_growth() -> Result<()> {
        let mut source = Catalog::default();
        let mut restored = Catalog::default();
        let padding = "z".repeat(65_000);
        for i in 0..66 {
            let mut key = Vec::new();
            model::encode_key(
                &mut [
                    (model::NAME, "probe"),
                    ("a", &padding),
                    ("host", &format!("主机{i}")),
                ],
                &mut key,
            )?;
            source.insert(fingerprint(&key), &key)?;
            restored.register(fingerprint(&key), &key)?;
        }
        // host=主机65 starts near the end of a key on the next arena page.
        let image = source.index_image()?.unwrap();
        drop(source);
        image.restore(&mut restored);
        assert_eq!(restored.indexed_on_open(), 66);
        let filter = Matcher {
            name: "host".into(),
            op: 0,
            value: "主机65".into(),
        }
        .compile()?;
        for i in 0..130 {
            let mut key = Vec::new();
            model::encode_key(
                &mut [
                    (model::NAME, "probe"),
                    ("host", "主机65"),
                    ("site", &i.to_string()),
                ],
                &mut key,
            )?;
            restored.insert(fingerprint(&key), &key)?;
        }
        for visible in [65, 66, 72, 195, 196] {
            assert_eq!(
                restored.matching(std::slice::from_ref(&filter), visible),
                (65..visible as u32).collect::<Vec<_>>()
            );
        }
        assert_eq!(restored.top_metrics(1), [("probe", 196)]);
        Ok(())
    }

    #[test]
    fn indexed_predicates_match_absent_labels_and_obey_the_snapshot() {
        let mut c = Catalog::default();
        for i in 0..4100 {
            let mut k = Vec::new();
            let host = i.to_string();
            let mut labels = vec![
                (model::NAME, "probe"),
                ("host", &host as &str),
                ("region", ["east", "west", "south"][i % 3]),
            ];
            if i % 5 != 0 {
                labels.push(("zone", if i % 2 == 0 { "a" } else { "b" }));
            }
            if (60..188).contains(&i) {
                labels.push(("rack", "one"));
            }
            if i < 220 && i % 2 == 0 {
                labels.push(("kind", "even"));
            }
            model::encode_key(&mut labels, &mut k).unwrap();
            c.insert(fingerprint(&k), &k).unwrap();
        }
        for (name, op, value) in [
            ("host", 0, "317"),
            ("host", 1, "10"),
            ("host", 2, "2.+"),
            ("zone", 0, ""),
            ("zone", 1, ""),
            ("zone", 1, "a"),
            ("zone", 2, "a|b"),
            ("zone", 2, "|b"),
            ("zone", 3, "a"),
            ("absent", 3, ".+"),
            ("region", 3, "east"),
            ("region", 2, ".*"),
        ] {
            let filters: Vec<_> = [("region", 2, "east|south"), (name, op, value)]
                .into_iter()
                .map(|(name, op, value)| {
                    Matcher {
                        name: name.into(),
                        op,
                        value: value.into(),
                    }
                    .compile()
                    .unwrap()
                })
                .collect();
            for visible in [2, 271, 3010, 4100] {
                let expected: Vec<_> = (0..visible as SeriesId)
                    .filter(|&id| {
                        filters
                            .iter()
                            .all(|f| f.matches(c.label(id, &f.matcher.name)))
                    })
                    .collect();
                assert_eq!(
                    c.matching(&filters, visible),
                    expected,
                    "{name} {op} {value}, visible {visible}"
                );
            }
        }
        let narrow = [
            ("kind", 0, "even"),
            ("rack", 0, "one"),
            ("region", 0, "south"),
            ("zone", 1, "a"),
        ]
        .map(|(name, op, value)| {
            Matcher {
                name: name.into(),
                op,
                value: value.into(),
            }
            .compile()
            .unwrap()
        });
        for visible in [60, 95, 161, 4100] {
            let expected = (60..188u32)
                .filter(|&i| i < visible as u32 && i % 10 == 0 && i % 3 == 2)
                .collect::<Vec<_>>();
            assert_eq!(c.matching(&narrow, visible), expected);
        }
        let matchers = [Matcher {
            name: "region".into(),
            op: 2,
            value: "east|south".into(),
        }];
        let mut calls = 0;
        let ids = c
            .try_matching(
                &matchers,
                4100,
                4100,
                |_, v| {
                    calls += 1;
                    matches!(v, "east" | "south")
                },
                || Ok(()),
            )
            .unwrap();
        assert_eq!(ids.len(), 2733);
        assert_eq!(calls, 4, "evaluate once per label value, including absence");
        assert!(
            c.try_matching(&[], 4100, 4096, |_, _| false, || Ok(()))
                .is_err()
        );
        let mut checks = 0;
        assert!(
            c.try_matching(
                &[],
                4100,
                4100,
                |_, _| false,
                || {
                    checks += 1;
                    ensure!(checks < 3, "timeout");
                    Ok(())
                }
            )
            .is_err()
        );
    }
    #[test]
    fn fingerprint_collision_and_visibility_are_independent() {
        let mut c = Catalog::default();
        let keys: Vec<_> = ["a", "b"]
            .iter()
            .map(|v| {
                let mut k = vec![];
                model::encode_key(
                    &mut [
                        (model::NAME, "cpu"),
                        ("host", v),
                        ("service", &"m".repeat(80)),
                    ],
                    &mut k,
                )
                .unwrap();
                k
            })
            .collect();
        for key in &keys {
            c.insert(42, key).unwrap();
        }
        assert_eq!(c.find(42, &keys[1]), Some(1));
        assert_eq!(c.find(42, &keys[0]), Some(0));
        let matches = [
            Matcher {
                name: "host".into(),
                op: 2,
                value: "a|b".into(),
            }
            .compile()
            .unwrap(),
            Matcher {
                name: "missing".into(),
                op: 1,
                value: "abc".into(),
            }
            .compile()
            .unwrap(),
        ];
        assert_eq!(c.matching(&matches, 1), vec![0]);
        assert_eq!(c.matching(&matches, 2), vec![0, 1]);
    }
}
