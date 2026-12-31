//! Compact interned arena for canonical series keys.
//! Compresses typical multi-million-series catalogs ~10-14x in RAM by interning
//! repeated `[u16 klen][u16 vlen][k][v]` label entries up to a bounded cap.
use crate::model::{SeriesId, fingerprint};
use hashbrown::HashTable;
use smallvec::SmallVec;
use std::hash::BuildHasher;

const ARENA_PAGE: usize = 4 * 1024 * 1024;
const MAX_INTERNED_PAIRS: usize = 262_144;
const MAX_INTERNED_ENTRY_LEN: usize = 256;

/// Stack-allocated canonical series key buffer (zero heap allocation for keys <= 256 bytes).
pub type KeyBytes = SmallVec<[u8; 256]>;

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
            let off = (span >> 16) as usize;
            &bytes[off..off + (span & 0xFFFF) as usize]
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
            let off = (span >> 16) as usize;
            hasher.hash_one(&bytes[off..off + (span & 0xFFFF) as usize])
        });
        Some(id)
    }
}

pub(super) struct Keys {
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
    pub(super) fn with_capacity(n: usize) -> Self {
        Self {
            spans: Vec::with_capacity(n),
            ..Self::default()
        }
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.spans.len()
    }

    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }

    pub(super) fn push(&mut self, key: &[u8]) {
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
    pub(super) fn encoded(&self, id: SeriesId) -> &[u8] {
        let span = self.spans[id as usize];
        let offset = (span >> 20) as usize;
        let len = (span & 0xF_FFFF) as usize;
        &self.pages[offset / ARENA_PAGE][offset % ARENA_PAGE..][..len]
    }

    #[inline]
    pub(super) fn next_entry<'a>(&'a self, enc: &'a [u8], i: &mut usize) -> &'a [u8] {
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
    pub(super) fn equals(&self, id: SeriesId, mut raw: &[u8]) -> bool {
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let entry = self.next_entry(enc, &mut i);
            let Some((head, tail)) = raw.split_at_checked(entry.len()) else {
                return false;
            };
            if !crate::kernel::key_equal(head, entry) {
                return false;
            }
            raw = tail;
        }
        raw.is_empty()
    }

    #[inline]
    pub(super) fn equals_id(&self, a: SeriesId, b: SeriesId) -> bool {
        let ea = self.encoded(a);
        let eb = self.encoded(b);
        if ea == eb {
            return true;
        }
        if !self.pairs.capped {
            return false;
        }
        let raw = self.decode_small(b);
        self.equals(a, &raw)
    }

    #[inline]
    pub(super) fn decode_into(&self, id: SeriesId, out: &mut Vec<u8>) {
        out.clear();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            out.extend_from_slice(self.next_entry(enc, &mut i));
        }
    }

    #[inline]
    pub(super) fn decode_small(&self, id: SeriesId) -> KeyBytes {
        let mut out = KeyBytes::new();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            out.extend_from_slice(self.next_entry(enc, &mut i));
        }
        out
    }

    #[inline]
    pub(super) fn fingerprint(&self, id: SeriesId) -> u64 {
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
    pub(super) fn for_each_label<'a>(&'a self, id: SeriesId, mut f: impl FnMut(&'a str, &'a str)) {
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
