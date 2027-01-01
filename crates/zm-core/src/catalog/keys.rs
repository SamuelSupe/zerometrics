//! Compact zero-duplicate canonical series key arena (`(NameId, ValueId)` LEB128 varint encoding).
use super::arena::{PAGE_MASK, PAGE_SHIFT, StringPool, push_paged};
use super::{NameId, ValueId};
use crate::model::{MAX_LABELS, MAX_SERIES_BYTES, NAME, SeriesId, fingerprint};
use anyhow::{Context, Result, ensure};
use smallvec::SmallVec;

const PREV_SLOTS: usize = 16;
pub type KeyBytes = SmallVec<[u8; 256]>;
pub(super) type PushPairs = SmallVec<[(NameId, ValueId, bool); 16]>;

#[inline(always)]
fn enc_u32(mut v: u32, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8 & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
#[inline(always)]
fn dec_u32(e: &[u8], i: &mut usize) -> u32 {
    let (mut v, mut sh) = (0u32, 0);
    loop {
        let b = e[*i];
        *i += 1;
        v |= u32::from(b & 0x7F) << sh;
        if b < 0x80 {
            return v;
        }
        sh += 7;
    }
}
fn dec_u32_checked(e: &[u8], i: &mut usize) -> Result<u32> {
    let (mut v, mut sh) = (0u32, 0u32);
    for _ in 0..5 {
        let b = *e.get(*i).context("truncated varint")?;
        *i += 1;
        ensure!(sh < 28 || b <= 0x0F, "varint overflow");
        v |= u32::from(b & 0x7F) << sh;
        if b < 0x80 {
            return Ok(v);
        }
        sh += 7;
    }
    anyhow::bail!("varint overflow")
}
#[inline(always)]
pub(super) fn push_kv(k: &[u8], v: &[u8], mut f: impl FnMut(&[u8])) {
    f(&(k.len() as u16).to_le_bytes());
    f(&(v.len() as u16).to_le_bytes());
    f(k);
    f(v);
}
#[inline]
fn next_kv<'a>(raw: &mut &'a [u8]) -> Option<(&'a [u8], &'a [u8])> {
    if raw.len() < 4 {
        return None;
    }
    let kl = u16::from_le_bytes([raw[0], raw[1]]) as usize;
    let vl = u16::from_le_bytes([raw[2], raw[3]]) as usize;
    let end = 4 + kl + vl;
    let head = raw.get(..end)?;
    *raw = &raw[end..];
    Some((&head[4..4 + kl], &head[4 + kl..end]))
}

#[derive(Default)]
pub(super) struct Keys {
    pages: Vec<Vec<u8>>,
    spans: Vec<u64>,
    prev_pairs: [(NameId, ValueId); PREV_SLOTS],
    prev_len: usize,
    scratch: Vec<u8>,
}

impl Keys {
    pub(super) fn with_capacity(n: usize) -> Self {
        Self {
            spans: Vec::with_capacity(n),
            ..Self::default()
        }
    }
    pub(super) fn len(&self) -> usize {
        self.spans.len()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }
    pub(super) fn push(
        &mut self,
        mut raw: &[u8],
        names: &mut StringPool,
        values: &mut StringPool,
        mut out_pairs: Option<&mut PushPairs>,
        mut on_new_name: impl FnMut(NameId, &StringPool),
    ) -> Result<()> {
        let mut chk = raw;
        while !chk.is_empty() {
            let (k, v) = next_kv(&mut chk).context("truncated key")?;
            for s in [k, v] {
                if !crate::kernel::ascii(s) {
                    std::str::from_utf8(s)?;
                }
            }
        }
        self.scratch.clear();
        if let Some(p) = out_pairs.as_deref_mut() {
            p.clear();
        }
        let mut idx = 0;
        while let Some((k, v)) = next_kv(&mut raw) {
            let hit = idx < self.prev_len && names.get_bytes(self.prev_pairs[idx].0) == k;
            let (nid, vid, is_new) = if hit && values.get_bytes(self.prev_pairs[idx].1) == v {
                (self.prev_pairs[idx].0, self.prev_pairs[idx].1, false)
            } else {
                let nid = if hit {
                    self.prev_pairs[idx].0
                } else {
                    let (nid, nn) = names.intern_bytes(k)?;
                    if nn {
                        on_new_name(nid, names);
                    }
                    nid
                };
                let (vid, nw) = values.intern_bytes(v)?;
                if idx < PREV_SLOTS {
                    self.prev_pairs[idx] = (nid, vid);
                }
                (nid, vid, nw)
            };
            enc_u32(nid, &mut self.scratch);
            enc_u32(vid, &mut self.scratch);
            if let Some(p) = out_pairs.as_deref_mut() {
                p.push((nid, vid, is_new));
            }
            idx += 1;
        }
        self.prev_len = idx.min(PREV_SLOTS);
        let len = self.scratch.len();
        ensure!(len <= 0xF_FFFF, "encoded key exceeds span limit");
        let off = push_paged(&mut self.pages, &self.scratch);
        self.spans.push(((off as u64) << 20) | (len as u64));
        Ok(())
    }
    pub(super) fn serialize_snapshot(&self, count: usize) -> Result<(Vec<u8>, Vec<u8>)> {
        let total: usize = self.spans[..count]
            .iter()
            .map(|&s| (s & 0xF_FFFF) as usize)
            .sum();
        let (mut lens, mut raw) = (Vec::with_capacity(count * 2), Vec::with_capacity(total));
        for id in 0..count as SeriesId {
            let enc = self.encoded(id);
            lens.extend_from_slice(&u16::try_from(enc.len()).context("key > u16")?.to_le_bytes());
            raw.extend_from_slice(enc);
        }
        Ok((lens, raw))
    }
    pub(super) fn from_snapshot_bytes(lens_bytes: &[u8], raw: &[u8]) -> Result<Self> {
        ensure!(lens_bytes.len().is_multiple_of(2), "odd key length table");
        let (mut pages, mut spans, mut pos) =
            (Vec::new(), Vec::with_capacity(lens_bytes.len() / 2), 0usize);
        for chunk in lens_bytes.as_chunks::<2>().0 {
            let len = u16::from_le_bytes(*chunk) as usize;
            let next = pos
                .checked_add(len)
                .filter(|&n| len > 0 && n <= raw.len())
                .context("bad key")?;
            spans.push(((push_paged(&mut pages, &raw[pos..next]) as u64) << 20) | (len as u64));
            pos = next;
        }
        ensure!(pos == raw.len(), "trailing bytes in keys snapshot");
        Ok(Self {
            pages,
            spans,
            ..Self::default()
        })
    }
    pub(super) fn validate_and_fingerprint(
        &self,
        id: SeriesId,
        names: &StringPool,
        values: &StringPool,
        buf: &mut KeyBytes,
        crc: &mut crc32fast::Hasher,
        nid_counts: &mut [usize],
    ) -> Result<u64> {
        buf.clear();
        let (enc, max_n, max_v) = (self.encoded(id), names.len() as u32, values.len() as u32);
        let (mut i, mut cnt, mut has_m, mut prev) = (0, 0, false, None::<&[u8]>);
        while i < enc.len() {
            let (nid, vid) = (dec_u32_checked(enc, &mut i)?, dec_u32_checked(enc, &mut i)?);
            ensure!(nid < max_n && vid < max_v, "snapshot id OOB");
            let (k, v) = (names.get_bytes(nid), values.get_bytes(vid));
            ensure!(
                !k.is_empty() && !v.is_empty() && prev.is_none_or(|p| p < k),
                "bad label"
            );
            (prev, has_m, cnt) = (Some(k), has_m || k == NAME.as_bytes(), cnt + 1);
            ensure!(cnt <= MAX_LABELS, "snapshot key exceeds label limit");
            nid_counts[nid as usize] += 1;
            push_kv(k, v, |s| buf.extend_from_slice(s));
        }
        ensure!(
            has_m && buf.len() <= MAX_SERIES_BYTES,
            "invalid snapshot series key"
        );
        crc.update(&(buf.len() as u16).to_le_bytes());
        crc.update(buf);
        Ok(fingerprint(buf))
    }
    #[inline]
    pub(super) fn encoded(&self, id: SeriesId) -> &[u8] {
        let sp = self.spans[id as usize];
        let (off, len) = ((sp >> 20) as usize, (sp & 0xF_FFFF) as usize);
        &self.pages[off >> PAGE_SHIFT][off & PAGE_MASK..][..len]
    }
    #[inline]
    pub(super) fn for_each_pair(&self, id: SeriesId, mut f: impl FnMut(NameId, ValueId)) {
        let (enc, mut i) = (self.encoded(id), 0);
        while i < enc.len() {
            let nid = dec_u32(enc, &mut i);
            f(nid, dec_u32(enc, &mut i));
        }
    }
    #[inline]
    pub(super) fn label_value_id(&self, id: SeriesId, target: NameId) -> Option<ValueId> {
        let mut hit = None;
        self.for_each_pair(id, |nid, vid| {
            if nid == target {
                hit = Some(vid);
            }
        });
        hit
    }
    pub(super) fn label_value_ids(
        &self,
        id: SeriesId,
        targets: &[NameId],
        out: &mut [Option<ValueId>],
    ) {
        assert_eq!(targets.len(), out.len());
        out.fill(None);
        self.for_each_pair(id, |nid, vid| {
            for (slot, &t) in out.iter_mut().zip(targets) {
                if t == nid && slot.is_none() {
                    *slot = Some(vid);
                }
            }
        });
    }
    #[inline]
    pub(super) fn equals(
        &self,
        id: SeriesId,
        names: &StringPool,
        values: &StringPool,
        mut raw: &[u8],
    ) -> bool {
        let (enc, mut i) = (self.encoded(id), 0);
        while i < enc.len() {
            let (nid, vid) = (dec_u32(enc, &mut i), dec_u32(enc, &mut i));
            let Some((k, v)) = next_kv(&mut raw) else {
                return false;
            };
            if !crate::kernel::key_equal(k, names.get_bytes(nid))
                || !crate::kernel::key_equal(v, values.get_bytes(vid))
            {
                return false;
            }
        }
        raw.is_empty()
    }
    pub(super) fn equals_id(&self, a: SeriesId, b: SeriesId) -> bool {
        self.encoded(a) == self.encoded(b)
    }
    pub(super) fn decode_into(
        &self,
        id: SeriesId,
        n: &StringPool,
        v: &StringPool,
        out: &mut Vec<u8>,
    ) {
        out.clear();
        self.for_each_pair(id, |ni, vi| {
            push_kv(n.get_bytes(ni), v.get_bytes(vi), |s| {
                out.extend_from_slice(s)
            })
        });
    }
    pub(super) fn decode_small(&self, id: SeriesId, n: &StringPool, v: &StringPool) -> KeyBytes {
        let mut out = KeyBytes::new();
        self.for_each_pair(id, |ni, vi| {
            push_kv(n.get_bytes(ni), v.get_bytes(vi), |s| {
                out.extend_from_slice(s)
            })
        });
        out
    }
}
