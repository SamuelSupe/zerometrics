//! Compact zero-duplicate canonical series key arena.
//!
//! Each canonical series key is encoded as a varint sequence of `(NameId, ValueId)`
//! pairs in canonical label-name byte order. All raw UTF-8 label name and value bytes
//! live once in `Catalog`'s unified [`StringPool`]s — completely eliminating the
//! `MAX_INTERNED_PAIRS` cliff and duplicate string copies across `Keys` and `Values`.
use super::arena::StringPool;
use super::{NameId, ValueId};
use crate::model::{SeriesId, fingerprint};
use anyhow::{Result, ensure};
use smallvec::SmallVec;

const ARENA_PAGE_SHIFT: usize = 22;
const ARENA_PAGE: usize = 1 << ARENA_PAGE_SHIFT;
const ARENA_PAGE_MASK: usize = ARENA_PAGE - 1;

const PREV_CACHE_SLOTS: usize = 16;

/// Stack-allocated canonical series key buffer (zero heap allocation for keys <= 256 bytes).
pub type KeyBytes = SmallVec<[u8; 256]>;
pub(super) type PushPairs = SmallVec<[(NameId, ValueId, bool); 16]>;

/// Fast prefix-tag varint encoding for dense `u32` IDs (1B `< 128`, 2B `< 16,512`,
/// 3B `< 4,210,816`, 5B full `u32::MAX` — unbounded with zero cap).
#[inline(always)]
fn encode_u32(v: u32, out: &mut Vec<u8>) {
    if v < 128 {
        out.push(v as u8);
    } else if v < 128 + 16_384 {
        let d = v - 128;
        out.push(0x80 | ((d >> 8) as u8));
        out.push(d as u8);
    } else if v < 128 + 16_384 + (63 << 16) {
        let d = v - (128 + 16_384);
        out.push(0xC0 + ((d >> 16) as u8));
        out.push((d >> 8) as u8);
        out.push(d as u8);
    } else {
        out.push(0xFF);
        out.extend_from_slice(&v.to_le_bytes());
    }
}

#[inline(always)]
fn decode_u32(enc: &[u8], i: &mut usize) -> u32 {
    let b0 = enc[*i];
    if b0 < 0x80 {
        *i += 1;
        b0 as u32
    } else if b0 < 0xC0 {
        let v = 128 + ((((b0 & 0x3F) as u32) << 8) | enc[*i + 1] as u32);
        *i += 2;
        v
    } else if b0 < 0xFF {
        let v = (128 + 16_384)
            + ((((b0 - 0xC0) as u32) << 16) | ((enc[*i + 1] as u32) << 8) | (enc[*i + 2] as u32));
        *i += 3;
        v
    } else {
        let v = u32::from_le_bytes([enc[*i + 1], enc[*i + 2], enc[*i + 3], enc[*i + 4]]);
        *i += 5;
        v
    }
}

/// Bounds-checked varint decoder used only when validating deserialized `CatalogSnapshot` keys.
#[inline(always)]
fn decode_u32_checked(enc: &[u8], i: &mut usize) -> Result<u32> {
    ensure!(*i < enc.len(), "truncated varint");
    let b0 = enc[*i];
    if b0 < 0x80 {
        *i += 1;
        Ok(b0 as u32)
    } else if b0 < 0xC0 {
        ensure!(*i + 2 <= enc.len(), "truncated 2B varint");
        let v = 128 + ((((b0 & 0x3F) as u32) << 8) | enc[*i + 1] as u32);
        *i += 2;
        Ok(v)
    } else if b0 < 0xFF {
        ensure!(*i + 3 <= enc.len(), "truncated 3B varint");
        let v = (128 + 16_384)
            + ((((b0 - 0xC0) as u32) << 16) | ((enc[*i + 1] as u32) << 8) | (enc[*i + 2] as u32));
        *i += 3;
        Ok(v)
    } else {
        ensure!(*i + 5 <= enc.len(), "truncated 5B varint");
        let v = u32::from_le_bytes([enc[*i + 1], enc[*i + 2], enc[*i + 3], enc[*i + 4]]);
        *i += 5;
        Ok(v)
    }
}

pub(super) struct Keys {
    pages: Vec<Vec<u8>>,
    spans: Vec<u64>,
    prev_pairs: [(NameId, ValueId); PREV_CACHE_SLOTS],
    prev_len: usize,
    scratch: Vec<u8>,
}

impl Default for Keys {
    fn default() -> Self {
        Self {
            pages: Vec::new(),
            spans: Vec::new(),
            prev_pairs: [(u32::MAX, u32::MAX); PREV_CACHE_SLOTS],
            prev_len: 0,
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

    /// Encode a canonical key into `(NameId, ValueId)` varints, interning any new
    /// label names/values once in `names`/`values`. Optionally emits `(nid, vid, val_is_new)`
    /// triples into `out_pairs` so live `Catalog::insert` can update postings without re-decoding.
    pub(super) fn push(
        &mut self,
        key: &[u8],
        names: &mut StringPool,
        values: &mut StringPool,
        mut out_pairs: Option<&mut PushPairs>,
        mut on_new_name: impl FnMut(NameId, &StringPool),
    ) -> Result<()> {
        self.scratch.clear();
        if let Some(pairs) = out_pairs.as_deref_mut() {
            pairs.clear();
        }
        let mut pos = 0usize;
        let mut idx = 0usize;
        while pos < key.len() {
            ensure!(key.len() - pos >= 4, "truncated canonical key header");
            let klen = u16::from_le_bytes([key[pos], key[pos + 1]]) as usize;
            let vlen = u16::from_le_bytes([key[pos + 2], key[pos + 3]]) as usize;
            let end = pos + 4 + klen + vlen;
            ensure!(end <= key.len(), "truncated canonical key entry");
            let k = &key[pos + 4..pos + 4 + klen];
            let v = &key[pos + 4 + klen..end];
            pos = end;

            // Fast path: consecutive scraped series typically share 75–85% of their labels.
            let (nid, vid, val_is_new) = if idx < self.prev_len {
                let (pn, pv) = self.prev_pairs[idx];
                if names.get_bytes(pn) == k {
                    if values.get_bytes(pv) == v {
                        (pn, pv, false)
                    } else {
                        let (vid, is_new) = values.intern_bytes(v)?;
                        self.prev_pairs[idx] = (pn, vid);
                        (pn, vid, is_new)
                    }
                } else {
                    let (nid, name_is_new) = names.intern_bytes(k)?;
                    if name_is_new {
                        on_new_name(nid, names);
                    }
                    let (vid, is_new) = values.intern_bytes(v)?;
                    self.prev_pairs[idx] = (nid, vid);
                    (nid, vid, is_new)
                }
            } else {
                let (nid, name_is_new) = names.intern_bytes(k)?;
                if name_is_new {
                    on_new_name(nid, names);
                }
                let (vid, is_new) = values.intern_bytes(v)?;
                if idx < PREV_CACHE_SLOTS {
                    self.prev_pairs[idx] = (nid, vid);
                }
                (nid, vid, is_new)
            };

            encode_u32(nid, &mut self.scratch);
            encode_u32(vid, &mut self.scratch);
            if let Some(pairs) = out_pairs.as_deref_mut() {
                pairs.push((nid, vid, val_is_new));
            }
            idx += 1;
        }
        self.prev_len = idx.min(PREV_CACHE_SLOTS);

        let enc_len = self.scratch.len();
        ensure!(enc_len <= 0xF_FFFF, "encoded key exceeds span limit");
        if self
            .pages
            .last()
            .is_none_or(|p| p.len() + enc_len > ARENA_PAGE)
        {
            self.pages.push(Vec::with_capacity(ARENA_PAGE));
        }
        let page_no = self.pages.len() - 1;
        let page = self.pages.last_mut().unwrap();
        let offset = (page_no << ARENA_PAGE_SHIFT) | page.len();
        self.spans.push(((offset as u64) << 20) | (enc_len as u64));
        page.extend_from_slice(&self.scratch);
        Ok(())
    }

    /// Serialize `0..count` encoded keys into `u16` LE lengths and raw concatenated varint bytes.
    pub(super) fn serialize_snapshot(&self, count: usize) -> Result<(Vec<u8>, Vec<u8>)> {
        let total_bytes: usize = self.spans[..count]
            .iter()
            .map(|&s| (s & 0xF_FFFF) as usize)
            .sum();
        let mut lens = Vec::with_capacity(count * 2);
        let mut raw = Vec::with_capacity(total_bytes);
        for id in 0..count as SeriesId {
            let enc = self.encoded(id);
            ensure!(
                enc.len() <= u16::MAX as usize,
                "encoded key length exceeds u16 snapshot limit"
            );
            lens.extend_from_slice(&(enc.len() as u16).to_le_bytes());
            raw.extend_from_slice(enc);
        }
        Ok((lens, raw))
    }

    /// Reconstruct `Keys` from snapshot `u16` LE lengths + raw varint bytes.
    /// Caller MUST validate decoded `(NameId, ValueId)` bounds via [`Self::validate_and_fingerprint`].
    pub(super) fn from_snapshot_bytes(lens_bytes: &[u8], raw: &[u8]) -> Result<Self> {
        ensure!(lens_bytes.len().is_multiple_of(2), "odd key length table");
        let count = lens_bytes.len() / 2;
        let mut pages: Vec<Vec<u8>> = Vec::new();
        let mut spans: Vec<u64> = Vec::with_capacity(count);
        let mut raw_pos = 0usize;
        let mut page_start = 0usize;
        let mut page_len = 0usize;
        let mut page_ranges: Vec<(usize, usize)> = Vec::new();

        for chunk in lens_bytes.as_chunks::<2>().0 {
            let len = u16::from_le_bytes(*chunk) as usize;
            ensure!(len > 0, "empty encoded key in snapshot");
            let next_pos = raw_pos
                .checked_add(len)
                .ok_or_else(|| anyhow::anyhow!("snapshot key offset overflow"))?;
            ensure!(next_pos <= raw.len(), "snapshot key extends past raw");
            if page_len > 0 && page_len + len > ARENA_PAGE {
                page_ranges.push((page_start, raw_pos));
                page_start = raw_pos;
                page_len = 0;
            }
            let page_no = page_ranges.len();
            let offset = (page_no << ARENA_PAGE_SHIFT) | page_len;
            spans.push(((offset as u64) << 20) | (len as u64));
            page_len += len;
            raw_pos = next_pos;
        }
        ensure!(raw_pos == raw.len(), "trailing bytes in keys snapshot");
        if page_len > 0 {
            page_ranges.push((page_start, raw_pos));
        }

        for &(a, b) in &page_ranges {
            let slice = &raw[a..b];
            let mut p = Vec::with_capacity(ARENA_PAGE.max(slice.len()));
            p.extend_from_slice(slice);
            pages.push(p);
        }

        Ok(Self {
            pages,
            spans,
            prev_pairs: [(u32::MAX, u32::MAX); PREV_CACHE_SLOTS],
            prev_len: 0,
            scratch: Vec::new(),
        })
    }

    /// Validate all `(nid, vid)` varints and bounds for series `id` AND compute its canonical
    /// key fingerprint in a single pass (used during parallel `CatalogSnapshot` restoration).
    #[inline]
    pub(super) fn validate_and_fingerprint(
        &self,
        id: SeriesId,
        names: &StringPool,
        values: &StringPool,
        buf: &mut KeyBytes,
    ) -> Result<u64> {
        buf.clear();
        let enc = self.encoded(id);
        let max_nid = names.len() as u32;
        let max_vid = values.len() as u32;
        let mut i = 0usize;
        while i < enc.len() {
            let nid = decode_u32_checked(enc, &mut i)?;
            let vid = decode_u32_checked(enc, &mut i)?;
            ensure!(nid < max_nid, "snapshot name id out of bounds");
            ensure!(vid < max_vid, "snapshot value id out of bounds");
            let k = names.get_bytes(nid);
            let v = values.get_bytes(vid);
            buf.extend_from_slice(&(k.len() as u16).to_le_bytes());
            buf.extend_from_slice(&(v.len() as u16).to_le_bytes());
            buf.extend_from_slice(k);
            buf.extend_from_slice(v);
        }
        Ok(fingerprint(buf))
    }

    #[inline]
    pub(super) fn encoded(&self, id: SeriesId) -> &[u8] {
        let span = self.spans[id as usize];
        let offset = (span >> 20) as usize;
        let len = (span & 0xF_FFFF) as usize;
        &self.pages[offset >> ARENA_PAGE_SHIFT][offset & ARENA_PAGE_MASK..][..len]
    }

    #[inline]
    pub(super) fn for_each_pair(&self, id: SeriesId, mut f: impl FnMut(NameId, ValueId)) {
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let nid = decode_u32(enc, &mut i);
            let vid = decode_u32(enc, &mut i);
            f(nid, vid);
        }
    }

    #[inline]
    pub(super) fn label_value_id(&self, id: SeriesId, target_nid: NameId) -> Option<ValueId> {
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let nid = decode_u32(enc, &mut i);
            let vid = decode_u32(enc, &mut i);
            if nid == target_nid {
                return Some(vid);
            }
        }
        None
    }

    #[inline]
    pub(super) fn label_value_ids(
        &self,
        id: SeriesId,
        target_nids: &[NameId],
        out: &mut [Option<ValueId>],
    ) {
        assert_eq!(
            target_nids.len(),
            out.len(),
            "target_nids and out must have equal length"
        );
        out.fill(None);
        if target_nids.is_empty() {
            return;
        }
        let enc = self.encoded(id);
        let mut i = 0;
        let mut found = 0usize;
        while i < enc.len() {
            let nid = decode_u32(enc, &mut i);
            let vid = decode_u32(enc, &mut i);
            for (slot, &target) in out.iter_mut().zip(target_nids) {
                if target == nid && slot.is_none() {
                    *slot = Some(vid);
                    found += 1;
                }
            }
            if found == target_nids.len() {
                break;
            }
        }
    }

    #[inline]
    pub(super) fn equals(
        &self,
        id: SeriesId,
        names: &StringPool,
        values: &StringPool,
        mut raw: &[u8],
    ) -> bool {
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let nid = decode_u32(enc, &mut i);
            let vid = decode_u32(enc, &mut i);
            if raw.len() < 4 {
                return false;
            }
            let klen = u16::from_le_bytes([raw[0], raw[1]]) as usize;
            let vlen = u16::from_le_bytes([raw[2], raw[3]]) as usize;
            let name = names.get_bytes(nid);
            let val = values.get_bytes(vid);
            if klen != name.len() || vlen != val.len() {
                return false;
            }
            let entry_len = 4 + klen + vlen;
            if raw.len() < entry_len {
                return false;
            }
            if klen < 64 && vlen < 64 && entry_len >= 64 {
                let mut stack_entry = [0u8; 132];
                stack_entry[..4].copy_from_slice(&raw[..4]);
                stack_entry[4..4 + klen].copy_from_slice(name);
                stack_entry[4 + klen..entry_len].copy_from_slice(val);
                if !crate::kernel::key_equal(&raw[..entry_len], &stack_entry[..entry_len]) {
                    return false;
                }
            } else if !crate::kernel::key_equal(&raw[4..4 + klen], name)
                || !crate::kernel::key_equal(&raw[4 + klen..entry_len], val)
            {
                return false;
            }
            raw = &raw[entry_len..];
        }
        raw.is_empty()
    }

    #[inline]
    pub(super) fn equals_id(&self, a: SeriesId, b: SeriesId) -> bool {
        self.encoded(a) == self.encoded(b)
    }

    #[inline]
    pub(super) fn decode_into(
        &self,
        id: SeriesId,
        names: &StringPool,
        values: &StringPool,
        out: &mut Vec<u8>,
    ) {
        out.clear();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let nid = decode_u32(enc, &mut i);
            let vid = decode_u32(enc, &mut i);
            let k = names.get_bytes(nid);
            let v = values.get_bytes(vid);
            out.extend_from_slice(&(k.len() as u16).to_le_bytes());
            out.extend_from_slice(&(v.len() as u16).to_le_bytes());
            out.extend_from_slice(k);
            out.extend_from_slice(v);
        }
    }

    #[inline]
    pub(super) fn decode_small(
        &self,
        id: SeriesId,
        names: &StringPool,
        values: &StringPool,
    ) -> KeyBytes {
        let mut out = KeyBytes::new();
        let enc = self.encoded(id);
        let mut i = 0;
        while i < enc.len() {
            let nid = decode_u32(enc, &mut i);
            let vid = decode_u32(enc, &mut i);
            let k = names.get_bytes(nid);
            let v = values.get_bytes(vid);
            out.extend_from_slice(&(k.len() as u16).to_le_bytes());
            out.extend_from_slice(&(v.len() as u16).to_le_bytes());
            out.extend_from_slice(k);
            out.extend_from_slice(v);
        }
        out
    }

    #[inline]
    pub(super) fn fingerprint(&self, id: SeriesId, names: &StringPool, values: &StringPool) -> u64 {
        let buf = self.decode_small(id, names, values);
        fingerprint(&buf)
    }
}
