//! Compact internal time-series data model for `zeroagent`.

use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::mem::size_of;
use xxhash_rust::xxh3::{Xxh3, xxh3_64};

/// Zero-overhead identity hasher for pre-hashed 64-bit `xxh3` series fingerprints.
#[derive(Default)]
pub struct IdentityU64Hasher(u64);

impl Hasher for IdentityU64Hasher {
    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxh3_64(bytes);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }
}

/// [`BuildHasherDefault`] alias for maps keyed by pre-hashed 64-bit series fingerprints.
pub type FingerprintBuildHasher = BuildHasherDefault<IdentityU64Hasher>;

/// Exact IEEE-754 bit pattern for Prometheus `StaleNaN`.
pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

/// Prometheus `StaleNaN` marker preserving exact IEEE-754 bit representation.
pub const STALE_NAN: f64 = f64::from_bits(STALE_NAN_BITS);

/// Returns `true` if `v` has the exact Prometheus `StaleNaN` bit pattern.
#[inline]
pub fn is_stale_nan(v: f64) -> bool {
    v.to_bits() == STALE_NAN_BITS
}

/// A single Prometheus label name/value pair.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Label {
    pub name: String,
    pub value: String,
}

impl Label {
    #[inline]
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }

    #[inline]
    pub fn estimate_bytes(&self) -> usize {
        size_of::<Self>() + self.name.len() + self.value.len()
    }
}

/// Compact 16-byte label span inside [`FlatBatch::bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlatLabel {
    pub name_off: u32,
    pub name_len: u32,
    pub val_off: u32,
    pub val_len: u32,
}

/// Compact 40-byte scalar time-series sample row indexing contiguous [`FlatLabel`]s
/// in [`FlatBatch::labels`] with an optional cached 64-bit `xxh3` series fingerprint.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FlatSample {
    pub label_start: u32,
    pub label_len: u32,
    /// Pre-computed canonical 64-bit `xxh3` series fingerprint (`0` means uncached).
    pub cached_fp: u64,
    pub value: f64,
    pub ts_ms: i64,
    pub start_ts_ms: i64,
}

const MAX_POOLED_FLAT_ARENAS: usize = 2;
const MAX_POOLED_BYTES_CAP: usize = 1024 * 1024;
const MAX_POOLED_LABELS_CAP: usize = 65_536;
const MAX_POOLED_SAMPLES_CAP: usize = 16_384;

type FlatArenaBufs = (Vec<u8>, Vec<FlatLabel>, Vec<FlatSample>);

thread_local! {
    static FLAT_BATCH_POOL: RefCell<Vec<FlatArenaBufs>> = const { RefCell::new(Vec::new()) };
}

/// Flat byte-arena Structure-of-Arrays (SoA) container for scalar samples eliminating
/// per-sample `Vec<Label>` and `String` heap allocations across ingest, scrape, merge,
/// relabel, dedup, aggregation, and Remote Write encoding.
#[derive(Debug, Default)]
pub struct FlatBatch {
    pub bytes: Vec<u8>,
    pub labels: Vec<FlatLabel>,
    pub samples: Vec<FlatSample>,
}

impl Clone for FlatBatch {
    fn clone(&self) -> Self {
        Self {
            bytes: self.bytes.clone(),
            labels: self.labels.clone(),
            samples: self.samples.clone(),
        }
    }
}

impl PartialEq for FlatBatch {
    fn eq(&self, other: &Self) -> bool {
        if self.samples.len() != other.samples.len() {
            return false;
        }
        for i in 0..self.samples.len() {
            let a = &self.samples[i];
            let b = &other.samples[i];
            if a.value != b.value || a.ts_ms != b.ts_ms || a.start_ts_ms != b.start_ts_ms {
                return false;
            }
            let al = self.sample_labels(i);
            let bl = other.sample_labels(i);
            if al.len() != bl.len() {
                return false;
            }
            for (la, lb) in al.iter().zip(bl.iter()) {
                if self.slice_at(la.name_off, la.name_len)
                    != other.slice_at(lb.name_off, lb.name_len)
                    || self.slice_at(la.val_off, la.val_len)
                        != other.slice_at(lb.val_off, lb.val_len)
                {
                    return false;
                }
            }
        }
        true
    }
}

impl Drop for FlatBatch {
    fn drop(&mut self) {
        let b_cap = self.bytes.capacity();
        let l_cap = self.labels.capacity();
        let s_cap = self.samples.capacity();
        if (b_cap == 0 && l_cap == 0 && s_cap == 0)
            || b_cap > MAX_POOLED_BYTES_CAP
            || l_cap > MAX_POOLED_LABELS_CAP
            || s_cap > MAX_POOLED_SAMPLES_CAP
        {
            return;
        }
        let _ = FLAT_BATCH_POOL.try_with(|cell| {
            if let Ok(mut pool) = cell.try_borrow_mut()
                && pool.len() < MAX_POOLED_FLAT_ARENAS
            {
                let mut b = std::mem::take(&mut self.bytes);
                let mut l = std::mem::take(&mut self.labels);
                let mut s = std::mem::take(&mut self.samples);
                b.clear();
                l.clear();
                s.clear();
                pool.push((b, l, s));
            }
        });
    }
}

impl FlatBatch {
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquire a pooled `FlatBatch` ensuring at least the requested capacities.
    pub fn with_capacity(bytes_cap: usize, labels_cap: usize, samples_cap: usize) -> Self {
        let pooled = FLAT_BATCH_POOL
            .try_with(|cell| cell.try_borrow_mut().ok().and_then(|mut p| p.pop()))
            .ok()
            .flatten();
        let (mut bytes, mut labels, mut samples) = pooled.unwrap_or_default();
        if bytes.capacity() < bytes_cap {
            bytes.reserve(bytes_cap);
        }
        if labels.capacity() < labels_cap {
            labels.reserve(labels_cap);
        }
        if samples.capacity() < samples_cap {
            samples.reserve(samples_cap);
        }
        Self {
            bytes,
            labels,
            samples,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.samples.len()
    }

    #[inline]
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.labels.clear();
        self.samples.clear();
    }

    /// O(1) memory footprint estimate for block sizing and global tenant backpressure.
    #[inline]
    pub fn estimate_bytes(&self) -> usize {
        if self.samples.is_empty() {
            return 0;
        }
        self.bytes
            .len()
            .saturating_add(self.labels.len().saturating_mul(size_of::<FlatLabel>()))
            .saturating_add(self.samples.len().saturating_mul(size_of::<FlatSample>()))
    }

    /// Append raw UTF-8 bytes into the arena, returning `(offset, len)` or `None` on `u32` overflow.
    #[inline]
    pub fn push_bytes(&mut self, data: &[u8]) -> Option<(u32, u32)> {
        let off = u32::try_from(self.bytes.len()).ok()?;
        let len = u32::try_from(data.len()).ok()?;
        off.checked_add(len)?;
        self.bytes.extend_from_slice(data);
        Some((off, len))
    }

    /// Append a `&str` into the arena, returning `(offset, len)`.
    #[inline]
    pub fn push_str(&mut self, s: &str) -> Option<(u32, u32)> {
        self.push_bytes(s.as_bytes())
    }

    /// Borrow raw bytes for a `(off, len)` span safely with zero panics.
    #[inline]
    pub fn slice_at(&self, off: u32, len: u32) -> &[u8] {
        let start = off as usize;
        let end = start.saturating_add(len as usize);
        self.bytes.get(start..end).unwrap_or(&[])
    }

    /// Borrow UTF-8 `&str` for a `(off, len)` span safely with zero panics.
    #[inline]
    pub fn str_at(&self, off: u32, len: u32) -> &str {
        std::str::from_utf8(self.slice_at(off, len)).unwrap_or("")
    }

    /// Borrow the contiguous [`FlatLabel`] slice for sample `idx`.
    #[inline]
    pub fn sample_labels(&self, idx: usize) -> &[FlatLabel] {
        let Some(s) = self.samples.get(idx) else {
            return &[];
        };
        let start = s.label_start as usize;
        let end = start.saturating_add(s.label_len as usize);
        self.labels.get(start..end).unwrap_or(&[])
    }

    /// Lookup a label value as raw bytes (works on sorted or unsorted labels; last-wins).
    #[inline]
    pub fn get_label_bytes(&self, sample_idx: usize, name: &[u8]) -> Option<&[u8]> {
        let ls = self.sample_labels(sample_idx);
        for l in ls.iter().rev() {
            if self.slice_at(l.name_off, l.name_len) == name {
                let v = self.slice_at(l.val_off, l.val_len);
                return (!v.is_empty()).then_some(v);
            }
        }
        None
    }

    /// Lookup a label value by name on sample `sample_idx`.
    #[inline]
    pub fn get_label(&self, sample_idx: usize, name: &str) -> Option<&str> {
        let v = self.get_label_bytes(sample_idx, name.as_bytes())?;
        std::str::from_utf8(v).ok()
    }

    /// Fast `__name__` lookup on a canonical sample (O(1) for standard lowercase ASCII labels).
    #[inline]
    pub fn metric_name_bytes(&self, sample_idx: usize) -> Option<&[u8]> {
        let ls = self.sample_labels(sample_idx);
        if let Some(first) = ls.first()
            && self.slice_at(first.name_off, first.name_len) == b"__name__"
        {
            let v = self.slice_at(first.val_off, first.val_len);
            return (!v.is_empty()).then_some(v);
        }
        let bytes = &self.bytes;
        ls.binary_search_by(|l| slice_in(bytes, l.name_off, l.name_len).cmp(b"__name__"))
            .ok()
            .map(|i| self.slice_at(ls[i].val_off, ls[i].val_len))
            .filter(|v| !v.is_empty())
    }

    /// Fast `__name__` lookup returning `&str`.
    #[inline]
    pub fn metric_name(&self, sample_idx: usize) -> Option<&str> {
        let v = self.metric_name_bytes(sample_idx)?;
        std::str::from_utf8(v).ok()
    }

    /// Canonicalize `self.labels[label_start..]` in-place (sort, dedup last-wins, drop empties)
    /// and push a [`FlatSample`] if at least one label remains.
    #[inline]
    pub fn finish_sample(
        &mut self,
        label_start: usize,
        value: f64,
        ts_ms: i64,
        start_ts_ms: i64,
    ) -> bool {
        if label_start > self.labels.len() {
            return false;
        }
        let kept = canonicalize_flat_slice(&self.bytes, &mut self.labels[label_start..]);
        self.labels.truncate(label_start + kept);
        if kept == 0 {
            return false;
        }
        let Ok(ls) = u32::try_from(label_start) else {
            self.labels.truncate(label_start);
            return false;
        };
        let Ok(ll) = u32::try_from(kept) else {
            self.labels.truncate(label_start);
            return false;
        };
        self.samples.push(FlatSample {
            label_start: ls,
            label_len: ll,
            cached_fp: 0,
            value,
            ts_ms,
            start_ts_ms,
        });
        true
    }

    /// Push a sample whose labels slice `(label_start, label_len)` is already canonicalized.
    #[inline]
    pub fn push_canonical_sample(
        &mut self,
        label_start: u32,
        label_len: u32,
        cached_fp: u64,
        value: f64,
        ts_ms: i64,
        start_ts_ms: i64,
    ) {
        if label_len == 0 {
            return;
        }
        self.samples.push(FlatSample {
            label_start,
            label_len,
            cached_fp,
            value,
            ts_ms,
            start_ts_ms,
        });
    }

    /// Return the 64-bit `xxh3` canonical fingerprint of sample `idx`, reusing `cached_fp` if set.
    #[inline]
    pub fn sample_fingerprint(&self, idx: usize) -> u64 {
        let Some(s) = self.samples.get(idx) else {
            return xxh3_64(&[]);
        };
        if s.cached_fp != 0 {
            return s.cached_fp;
        }
        let ls = self.sample_labels(idx);
        fingerprint_flat_canonical(&self.bytes, ls)
    }

    /// Compute and cache the 64-bit `xxh3` canonical fingerprint directly on `self.samples[idx]`.
    #[inline]
    pub fn sample_fingerprint_and_cache(&mut self, idx: usize) -> u64 {
        let Some(s) = self.samples.get(idx) else {
            return xxh3_64(&[]);
        };
        if s.cached_fp != 0 {
            return s.cached_fp;
        }
        let start = s.label_start as usize;
        let end = start.saturating_add(s.label_len as usize);
        let fp =
            fingerprint_flat_canonical(&self.bytes, self.labels.get(start..end).unwrap_or(&[]));
        self.samples[idx].cached_fp = fp;
        fp
    }

    /// Zero-allocation streaming `xxh3` fingerprint over all canonical labels except
    /// `__name__`, `le`, and `quantile` (used for OpenMetrics `_created` matching).
    #[inline]
    pub fn non_name_fingerprint(&self, idx: usize) -> u64 {
        let ls = self.sample_labels(idx);
        non_name_fingerprint_flat(&self.bytes, ls)
    }

    /// Append all samples from `other` into `self`, rebasing byte and label offsets cleanly.
    pub fn append_flat(&mut self, other: &FlatBatch) {
        if other.is_empty() {
            return;
        }
        let Ok(byte_base) = u32::try_from(self.bytes.len()) else {
            return;
        };
        let Ok(label_base) = u32::try_from(self.labels.len()) else {
            return;
        };
        if byte_base.checked_add(other.bytes.len() as u32).is_none()
            || label_base.checked_add(other.labels.len() as u32).is_none()
        {
            // Fallback per-sample copy if raw arena concatenation would overflow u32.
            for i in 0..other.samples.len() {
                self.copy_sample_from(other, i);
            }
            return;
        }
        self.bytes.extend_from_slice(&other.bytes);
        self.labels.reserve(other.labels.len());
        for l in &other.labels {
            self.labels.push(FlatLabel {
                name_off: l.name_off + byte_base,
                name_len: l.name_len,
                val_off: l.val_off + byte_base,
                val_len: l.val_len,
            });
        }
        self.samples.reserve(other.samples.len());
        for s in &other.samples {
            self.samples.push(FlatSample {
                label_start: s.label_start + label_base,
                label_len: s.label_len,
                cached_fp: s.cached_fp,
                value: s.value,
                ts_ms: s.ts_ms,
                start_ts_ms: s.start_ts_ms,
            });
        }
    }

    /// Copy a single sample `sample_idx` from `src` into `self`.
    pub fn copy_sample_from(&mut self, src: &FlatBatch, sample_idx: usize) {
        let Some(s) = src.samples.get(sample_idx) else {
            return;
        };
        let ls = src.sample_labels(sample_idx);
        let label_start = self.labels.len();
        self.labels.reserve(ls.len());
        for l in ls {
            let name = src.slice_at(l.name_off, l.name_len);
            let val = src.slice_at(l.val_off, l.val_len);
            let Some((no, nl)) = self.push_bytes(name) else {
                self.labels.truncate(label_start);
                return;
            };
            let Some((vo, vl)) = self.push_bytes(val) else {
                self.labels.truncate(label_start);
                return;
            };
            self.labels.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
        let Ok(start_u32) = u32::try_from(label_start) else {
            self.labels.truncate(label_start);
            return;
        };
        let Ok(len_u32) = u32::try_from(ls.len()) else {
            self.labels.truncate(label_start);
            return;
        };
        self.samples.push(FlatSample {
            label_start: start_u32,
            label_len: len_u32,
            cached_fp: s.cached_fp,
            value: s.value,
            ts_ms: s.ts_ms,
            start_ts_ms: s.start_ts_ms,
        });
    }

    /// Convert and append a legacy [`SeriesSample`] into `self`.
    pub fn push_legacy_sample(&mut self, sample: &SeriesSample) {
        let label_start = self.labels.len();
        self.labels.reserve(sample.labels.len());
        for l in &sample.labels {
            if l.name.is_empty() || l.value.is_empty() {
                continue;
            }
            let Some((no, nl)) = self.push_bytes(l.name.as_bytes()) else {
                self.labels.truncate(label_start);
                return;
            };
            let Some((vo, vl)) = self.push_bytes(l.value.as_bytes()) else {
                self.labels.truncate(label_start);
                return;
            };
            self.labels.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
        self.finish_sample(label_start, sample.value, sample.ts_ms, sample.start_ts_ms);
    }

    /// Materialize a single sample as a legacy owned [`SeriesSample`].
    pub fn to_legacy_sample(&self, idx: usize) -> Option<SeriesSample> {
        let s = self.samples.get(idx)?;
        let ls = self.sample_labels(idx);
        let mut labels = Vec::with_capacity(ls.len());
        for l in ls {
            labels.push(Label {
                name: self.str_at(l.name_off, l.name_len).to_owned(),
                value: self.str_at(l.val_off, l.val_len).to_owned(),
            });
        }
        Some(SeriesSample {
            labels,
            value: s.value,
            ts_ms: s.ts_ms,
            start_ts_ms: s.start_ts_ms,
        })
    }

    /// Materialize all samples into a legacy `Vec<SeriesSample>`.
    pub fn to_legacy_samples(&self) -> Vec<SeriesSample> {
        let mut out = Vec::with_capacity(self.samples.len());
        for i in 0..self.samples.len() {
            if let Some(s) = self.to_legacy_sample(i) {
                out.push(s);
            }
        }
        out
    }

    /// Merge target labels across the entire batch in ONE linear pass, copying each target
    /// label's bytes into `self.bytes` only ONCE for the whole batch and honoring Prometheus
    /// `honor_labels` (`exported_<name>` collision renaming when `honor_labels == false`).
    pub fn merge_target_labels_batch(&mut self, target_labels: &[Label], honor_labels: bool) {
        if self.samples.is_empty() || target_labels.is_empty() {
            return;
        }
        // Intern target labels ONCE into `self.bytes`, sorted strictly by name.
        let mut tgt: SmallVec<[FlatLabel; 8]> = SmallVec::with_capacity(target_labels.len());
        for tl in target_labels {
            if tl.name.is_empty() || tl.value.is_empty() {
                continue;
            }
            let Some((no, nl)) = self.push_bytes(tl.name.as_bytes()) else {
                return;
            };
            let Some((vo, vl)) = self.push_bytes(tl.value.as_bytes()) else {
                return;
            };
            tgt.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
        let tgt_len = canonicalize_flat_slice(&self.bytes, &mut tgt);
        tgt.truncate(tgt_len);
        if tgt.is_empty() {
            return;
        }

        // Lazy cache for `"exported_<name>"` spans so even colliding labels allocate at most once per batch.
        let mut exported_name_spans: SmallVec<[Option<(u32, u32)>; 8]> =
            SmallVec::from_elem(None, tgt.len());

        let old_labels = std::mem::take(&mut self.labels);
        let mut new_labels =
            Vec::with_capacity(old_labels.len() + self.samples.len().saturating_mul(tgt.len()));
        let mut collisions: SmallVec<[FlatLabel; 4]> = SmallVec::new();
        let bytes = &mut self.bytes;

        for s in &mut self.samples {
            let start = s.label_start as usize;
            let end = start.saturating_add(s.label_len as usize);
            let old_slice = old_labels.get(start..end).unwrap_or(&[]);
            let new_start = new_labels.len();
            collisions.clear();

            let mut oi = 0usize;
            let mut ti = 0usize;
            let mut modified = false;

            while oi < old_slice.len() && ti < tgt.len() {
                let ol = old_slice[oi];
                let tl = tgt[ti];
                let oname = slice_in(bytes, ol.name_off, ol.name_len);
                let tname = slice_in(bytes, tl.name_off, tl.name_len);
                match oname.cmp(tname) {
                    std::cmp::Ordering::Less => {
                        new_labels.push(ol);
                        oi += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        new_labels.push(tl);
                        ti += 1;
                        modified = true;
                    }
                    std::cmp::Ordering::Equal => {
                        if honor_labels {
                            new_labels.push(ol);
                        } else {
                            new_labels.push(tl);
                            modified = true;
                            let exp_span = match exported_name_spans[ti] {
                                Some(sp) => Some(sp),
                                None => {
                                    let tname_len = tl.name_len as usize;
                                    let mut tmp: SmallVec<[u8; 64]> =
                                        SmallVec::with_capacity(9 + tname_len);
                                    tmp.extend_from_slice(b"exported_");
                                    tmp.extend_from_slice(slice_in(
                                        bytes,
                                        tl.name_off,
                                        tl.name_len,
                                    ));
                                    let sp = (u32::try_from(bytes.len()).ok())
                                        .zip(u32::try_from(tmp.len()).ok())
                                        .filter(|&(off, len)| off.checked_add(len).is_some())
                                        .map(|(off, len)| {
                                            bytes.extend_from_slice(&tmp);
                                            (off, len)
                                        });
                                    exported_name_spans[ti] = sp;
                                    sp
                                }
                            };
                            if let Some((eno, enl)) = exp_span {
                                collisions.push(FlatLabel {
                                    name_off: eno,
                                    name_len: enl,
                                    val_off: ol.val_off,
                                    val_len: ol.val_len,
                                });
                            }
                        }
                        oi += 1;
                        ti += 1;
                    }
                }
            }
            if oi < old_slice.len() {
                new_labels.extend_from_slice(&old_slice[oi..]);
            }
            if ti < tgt.len() {
                new_labels.extend_from_slice(&tgt[ti..]);
                modified = true;
            }

            // Insert any `exported_<name>` labels in canonical position if not already present.
            if !collisions.is_empty() {
                for cl in &collisions {
                    let cname = slice_in(bytes, cl.name_off, cl.name_len);
                    let cur = &new_labels[new_start..];
                    if let Err(pos) =
                        cur.binary_search_by(|l| slice_in(bytes, l.name_off, l.name_len).cmp(cname))
                    {
                        new_labels.insert(new_start + pos, *cl);
                    }
                }
            }

            s.label_start = new_start as u32;
            s.label_len = (new_labels.len() - new_start) as u32;
            if modified {
                s.cached_fp = 0;
            }
        }

        self.labels = new_labels;
    }

    /// Merge external labels across the entire batch in ONE linear pass, copying each
    /// external label's bytes into `self.bytes` only ONCE for the whole batch.
    pub fn apply_external_labels_batch(
        &mut self,
        external_labels: &BTreeMap<String, String>,
        override_existing: bool,
    ) {
        if self.samples.is_empty() || external_labels.is_empty() {
            return;
        }
        // `BTreeMap` iterates in strictly sorted key order already!
        let mut ext: SmallVec<[FlatLabel; 8]> = SmallVec::with_capacity(external_labels.len());
        for (k, v) in external_labels {
            if k.is_empty() || v.is_empty() {
                continue;
            }
            let Some((no, nl)) = self.push_bytes(k.as_bytes()) else {
                return;
            };
            let Some((vo, vl)) = self.push_bytes(v.as_bytes()) else {
                return;
            };
            ext.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
        if ext.is_empty() {
            return;
        }

        let old_labels = std::mem::take(&mut self.labels);
        let mut new_labels =
            Vec::with_capacity(old_labels.len() + self.samples.len().saturating_mul(ext.len()));

        for s in &mut self.samples {
            let start = s.label_start as usize;
            let end = start.saturating_add(s.label_len as usize);
            let old_slice = old_labels.get(start..end).unwrap_or(&[]);
            let new_start = new_labels.len();

            let mut oi = 0usize;
            let mut ei = 0usize;
            let mut modified = false;

            while oi < old_slice.len() && ei < ext.len() {
                let ol = old_slice[oi];
                let el = ext[ei];
                let oname = slice_in(&self.bytes, ol.name_off, ol.name_len);
                let ename = slice_in(&self.bytes, el.name_off, el.name_len);
                match oname.cmp(ename) {
                    std::cmp::Ordering::Less => {
                        new_labels.push(ol);
                        oi += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        new_labels.push(el);
                        ei += 1;
                        modified = true;
                    }
                    std::cmp::Ordering::Equal => {
                        if override_existing {
                            new_labels.push(el);
                            if slice_in(&self.bytes, ol.val_off, ol.val_len)
                                != slice_in(&self.bytes, el.val_off, el.val_len)
                            {
                                modified = true;
                            }
                        } else {
                            new_labels.push(ol);
                        }
                        oi += 1;
                        ei += 1;
                    }
                }
            }
            if oi < old_slice.len() {
                new_labels.extend_from_slice(&old_slice[oi..]);
            }
            if ei < ext.len() {
                new_labels.extend_from_slice(&ext[ei..]);
                modified = true;
            }

            s.label_start = new_start as u32;
            s.label_len = (new_labels.len() - new_start) as u32;
            if modified {
                s.cached_fp = 0;
            }
        }

        self.labels = new_labels;
    }
}

#[inline]
pub(crate) fn slice_in(bytes: &[u8], off: u32, len: u32) -> &[u8] {
    let start = off as usize;
    let end = start.saturating_add(len as usize);
    bytes.get(start..end).unwrap_or(&[])
}

/// Returns `true` if `labels` inside `bytes` are strictly sorted by name with non-empty names/values.
#[inline]
pub fn is_canonical_flat(bytes: &[u8], labels: &[FlatLabel]) -> bool {
    let mut prev: Option<&[u8]> = None;
    for l in labels {
        if l.name_len == 0 || l.val_len == 0 {
            return false;
        }
        let name = slice_in(bytes, l.name_off, l.name_len);
        if let Some(p) = prev
            && p >= name
        {
            return false;
        }
        prev = Some(name);
    }
    true
}

/// Canonicalize a slice of [`FlatLabel`]s in-place (sort by name, dedup last-wins, drop empty),
/// returning the kept length. Zero heap allocations.
#[inline]
pub fn canonicalize_flat_slice(bytes: &[u8], labels: &mut [FlatLabel]) -> usize {
    if is_canonical_flat(bytes, labels) {
        return labels.len();
    }
    // Insertion sort for typical small label sets (<= 24 labels) avoids any merge-sort heap buffer!
    let len = labels.len();
    if len <= 24 {
        for i in 1..len {
            let cur = labels[i];
            let cur_name = slice_in(bytes, cur.name_off, cur.name_len);
            let mut j = i;
            while j > 0 {
                let prev = labels[j - 1];
                if slice_in(bytes, prev.name_off, prev.name_len) > cur_name {
                    labels[j] = prev;
                    j -= 1;
                } else {
                    break;
                }
            }
            labels[j] = cur;
        }
    } else {
        labels.sort_by(|a, b| {
            slice_in(bytes, a.name_off, a.name_len).cmp(slice_in(bytes, b.name_off, b.name_len))
        });
    }

    let mut write = 0usize;
    for read in 0..len {
        let cur = labels[read];
        let is_last_for_name = read + 1 == len
            || slice_in(bytes, cur.name_off, cur.name_len)
                != slice_in(bytes, labels[read + 1].name_off, labels[read + 1].name_len);
        if is_last_for_name && cur.name_len > 0 && cur.val_len > 0 {
            labels[write] = cur;
            write += 1;
        }
    }
    write
}

/// Fast 64-bit `xxh3` fingerprint over an already-canonical [`FlatLabel`] slice.
/// Produces the exact same digest as [`fingerprint_canonical`].
#[inline]
pub fn fingerprint_flat_canonical(bytes: &[u8], labels: &[FlatLabel]) -> u64 {
    let mut stack = [0u8; 512];
    let mut pos = 0usize;
    for (idx, l) in labels.iter().enumerate() {
        let name = slice_in(bytes, l.name_off, l.name_len);
        let val = slice_in(bytes, l.val_off, l.val_len);
        let need = 8usize.saturating_add(name.len()).saturating_add(val.len());
        if pos.saturating_add(need) > stack.len() {
            let mut hasher = Xxh3::new();
            hasher.update(&stack[..pos]);
            for rem in &labels[idx..] {
                hash_pair_into(
                    &mut hasher,
                    slice_in(bytes, rem.name_off, rem.name_len),
                    slice_in(bytes, rem.val_off, rem.val_len),
                );
            }
            return hasher.digest();
        }
        stack[pos..pos + 4].copy_from_slice(&(name.len() as u32).to_le_bytes());
        pos += 4;
        stack[pos..pos + name.len()].copy_from_slice(name);
        pos += name.len();
        stack[pos..pos + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
        pos += 4;
        stack[pos..pos + val.len()].copy_from_slice(val);
        pos += val.len();
    }
    xxh3_64(&stack[..pos])
}

/// Zero-alloc streaming `xxh3` fingerprint over canonical [`FlatLabel`]s excluding
/// `__name__`, `le`, and `quantile`.
#[inline]
pub fn non_name_fingerprint_flat(bytes: &[u8], labels: &[FlatLabel]) -> u64 {
    let mut stack = [0u8; 512];
    let mut pos = 0usize;
    for (idx, l) in labels.iter().enumerate() {
        let name = slice_in(bytes, l.name_off, l.name_len);
        if name == b"__name__" || name == b"le" || name == b"quantile" {
            continue;
        }
        let val = slice_in(bytes, l.val_off, l.val_len);
        let need = 8usize.saturating_add(name.len()).saturating_add(val.len());
        if pos.saturating_add(need) > stack.len() {
            let mut hasher = Xxh3::new();
            hasher.update(&stack[..pos]);
            for rem in &labels[idx..] {
                let rn = slice_in(bytes, rem.name_off, rem.name_len);
                if rn == b"__name__" || rn == b"le" || rn == b"quantile" {
                    continue;
                }
                hash_pair_into(&mut hasher, rn, slice_in(bytes, rem.val_off, rem.val_len));
            }
            return hasher.digest();
        }
        stack[pos..pos + 4].copy_from_slice(&(name.len() as u32).to_le_bytes());
        pos += 4;
        stack[pos..pos + name.len()].copy_from_slice(name);
        pos += name.len();
        stack[pos..pos + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
        pos += 4;
        stack[pos..pos + val.len()].copy_from_slice(val);
        pos += val.len();
    }
    xxh3_64(&stack[..pos])
}

/// A scalar float time-series sample with optional Prometheus RW v2 start timestamp.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesSample {
    pub labels: Vec<Label>,
    pub value: f64,
    pub ts_ms: i64,
    pub start_ts_ms: i64,
}

impl SeriesSample {
    pub fn estimate_bytes(&self) -> usize {
        size_of::<Self>() + labels_estimate_bytes(&self.labels)
    }
}

/// A Prometheus native histogram observation (supports exponential & custom buckets).
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesHistogram {
    pub labels: Vec<Label>,
    pub histogram: zm_core::wire::Histogram,
}

impl SeriesHistogram {
    pub fn estimate_bytes(&self) -> usize {
        let h = &self.histogram;
        let vec_bytes = h.negative_spans.len() * size_of::<zm_core::wire::Span>()
            + h.negative_deltas.len() * size_of::<i64>()
            + h.negative_counts.len() * size_of::<f64>()
            + h.positive_spans.len() * size_of::<zm_core::wire::Span>()
            + h.positive_deltas.len() * size_of::<i64>()
            + h.positive_counts.len() * size_of::<f64>()
            + h.custom_values.len() * size_of::<f64>();
        size_of::<Self>() + labels_estimate_bytes(&self.labels) + vec_bytes
    }
}

/// A Prometheus exemplar linked to a series.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesExemplar {
    pub series_labels: Vec<Label>,
    pub exemplar_labels: Vec<Label>,
    pub value: f64,
    pub ts_ms: i64,
}

impl SeriesExemplar {
    pub fn estimate_bytes(&self) -> usize {
        size_of::<Self>()
            + labels_estimate_bytes(&self.series_labels)
            + labels_estimate_bytes(&self.exemplar_labels)
    }
}

/// Prometheus metric family metadata.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SeriesMetadata {
    pub metric_family: String,
    pub kind: i32,
    pub help: String,
    pub unit: String,
}

impl SeriesMetadata {
    pub fn estimate_bytes(&self) -> usize {
        size_of::<Self>() + self.metric_family.len() + self.help.len() + self.unit.len()
    }
}

/// A batch of collected metrics flowing through the `zeroagent` pipeline.
///
/// Hot-path decoders and scrapers store scalar samples in [`AgentBatch::flat`] (zero
/// per-sample heap allocations), while [`AgentBatch::samples`] remains supported for
/// legacy callers and unit tests.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AgentBatch {
    pub samples: Vec<SeriesSample>,
    pub flat: FlatBatch,
    pub histograms: Vec<SeriesHistogram>,
    pub exemplars: Vec<SeriesExemplar>,
    pub metadata: Vec<SeriesMetadata>,
}

impl AgentBatch {
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
            && self.flat.is_empty()
            && self.histograms.is_empty()
            && self.exemplars.is_empty()
            && self.metadata.is_empty()
    }

    /// Total number of scalar samples across both `flat` and `samples`.
    #[inline]
    pub fn sample_count(&self) -> usize {
        self.samples.len() + self.flat.len()
    }

    /// Total number of time-series observations (samples + histograms + exemplars).
    #[inline]
    pub fn observation_count(&self) -> usize {
        self.sample_count() + self.histograms.len() + self.exemplars.len()
    }

    /// Total number of entries including metadata.
    #[inline]
    pub fn total_items(&self) -> usize {
        self.observation_count() + self.metadata.len()
    }

    /// Rough heap + stack byte footprint used for block sizing and backpressure accounting.
    pub fn estimate_bytes(&self) -> usize {
        let mut total = size_of::<Self>().saturating_add(self.flat.estimate_bytes());
        for s in &self.samples {
            total = total.saturating_add(s.estimate_bytes());
        }
        for h in &self.histograms {
            total = total.saturating_add(h.estimate_bytes());
        }
        for e in &self.exemplars {
            total = total.saturating_add(e.estimate_bytes());
        }
        for m in &self.metadata {
            total = total.saturating_add(m.estimate_bytes());
        }
        total
    }

    /// Append all contents of `other` into `self`.
    pub fn extend(&mut self, mut other: AgentBatch) {
        self.samples.append(&mut other.samples);
        if self.flat.is_empty() {
            self.flat = std::mem::take(&mut other.flat);
        } else {
            self.flat.append_flat(&other.flat);
        }
        self.histograms.append(&mut other.histograms);
        self.exemplars.append(&mut other.exemplars);
        self.metadata.append(&mut other.metadata);
    }

    pub fn clear(&mut self) {
        self.samples.clear();
        self.flat.clear();
        self.histograms.clear();
        self.exemplars.clear();
        self.metadata.clear();
    }

    /// Materialize any `flat` samples into `self.samples` (primarily for tests / debug callers).
    pub fn materialize_legacy_samples(&mut self) {
        if self.flat.is_empty() {
            return;
        }
        self.samples.reserve(self.flat.len());
        for i in 0..self.flat.len() {
            if let Some(s) = self.flat.to_legacy_sample(i) {
                self.samples.push(s);
            }
        }
        self.flat.clear();
    }

    /// Return a cloned `Vec<SeriesSample>` combining both `samples` and `flat`.
    pub fn all_samples_cloned(&self) -> Vec<SeriesSample> {
        let mut out = Vec::with_capacity(self.sample_count());
        out.extend(self.samples.iter().cloned());
        for i in 0..self.flat.len() {
            if let Some(s) = self.flat.to_legacy_sample(i) {
                out.push(s);
            }
        }
        out
    }
}

#[inline]
pub fn labels_estimate_bytes(labels: &[Label]) -> usize {
    labels
        .iter()
        .fold(0usize, |acc, l| acc.saturating_add(l.estimate_bytes()))
}

/// Returns `true` if `labels` is already canonical (non-empty names & values, strictly sorted by name).
#[inline]
pub fn is_canonical(labels: &[Label]) -> bool {
    let mut prev: Option<&str> = None;
    for l in labels {
        if l.name.is_empty() || l.value.is_empty() {
            return false;
        }
        if let Some(p) = prev
            && p >= l.name.as_str()
        {
            return false;
        }
        prev = Some(l.name.as_str());
    }
    true
}

/// Canonically normalizes a label vector in place:
/// - sorts by label name (stable, so later duplicate entries win),
/// - deduplicates duplicate label names (keeping the last occurrence),
/// - removes labels with empty names or empty values (Prometheus semantics).
pub fn normalize_labels(labels: &mut Vec<Label>) {
    if is_canonical(labels) {
        return;
    }
    // Stable sort by name so later occurrences of a duplicate name follow earlier ones.
    labels.sort_by(|a, b| a.name.cmp(&b.name));
    // Collapse duplicates keeping the last occurrence, then drop empty names/values.
    let len = labels.len();
    if len > 1 {
        let mut write = 0usize;
        for read in 0..len {
            let is_last_for_name = read + 1 == len || labels[read].name != labels[read + 1].name;
            if is_last_for_name && !labels[read].name.is_empty() && !labels[read].value.is_empty() {
                if write != read {
                    labels.swap(write, read);
                }
                write += 1;
            }
        }
        labels.truncate(write);
    } else if len == 1 && (labels[0].name.is_empty() || labels[0].value.is_empty()) {
        labels.clear();
    }
}

/// Fast 64-bit `xxh3` series fingerprint for an already-canonical (sorted, deduplicated,
/// non-empty) label slice. Produces the exact same digest as [`fingerprint`].
#[inline]
pub fn fingerprint_canonical(labels: &[Label]) -> u64 {
    let mut stack = [0u8; 512];
    let mut pos = 0usize;
    for (idx, l) in labels.iter().enumerate() {
        let name = l.name.as_bytes();
        let val = l.value.as_bytes();
        let need = 8usize.saturating_add(name.len()).saturating_add(val.len());
        if pos.saturating_add(need) > stack.len() {
            let mut hasher = Xxh3::new();
            hasher.update(&stack[..pos]);
            for rem in &labels[idx..] {
                hash_pair_into(&mut hasher, rem.name.as_bytes(), rem.value.as_bytes());
            }
            return hasher.digest();
        }
        stack[pos..pos + 4].copy_from_slice(&(name.len() as u32).to_le_bytes());
        pos += 4;
        stack[pos..pos + name.len()].copy_from_slice(name);
        pos += name.len();
        stack[pos..pos + 4].copy_from_slice(&(val.len() as u32).to_le_bytes());
        pos += 4;
        stack[pos..pos + val.len()].copy_from_slice(val);
        pos += val.len();
    }
    xxh3_64(&stack[..pos])
}

/// Fast order-independent 64-bit `xxh3` series fingerprint over canonical `(name, value)` pairs.
///
/// Empty label names/values are ignored; duplicate label names follow last-wins semantics
/// consistent with [`normalize_labels`]. Length-prefixed hashing prevents boundary collisions.
pub fn fingerprint(labels: &[Label]) -> u64 {
    if is_canonical(labels) {
        return fingerprint_canonical(labels);
    }

    // Slow path for unnormalized input: sort indices without cloning Strings.
    let mut hasher = Xxh3::new();
    let mut order: SmallVec<[usize; 16]> = (0..labels.len()).collect();
    order.sort_by(|&a, &b| labels[a].name.cmp(&labels[b].name).then_with(|| a.cmp(&b)));

    let len = order.len();
    for pos in 0..len {
        let idx = order[pos];
        let is_last = pos + 1 == len || labels[idx].name != labels[order[pos + 1]].name;
        if is_last && !labels[idx].name.is_empty() && !labels[idx].value.is_empty() {
            hash_pair_into(
                &mut hasher,
                labels[idx].name.as_bytes(),
                labels[idx].value.as_bytes(),
            );
        }
    }
    hasher.digest()
}

/// Zero-alloc streaming `xxh3` pair helper shared across canonical fingerprint computations.
#[inline]
pub fn hash_pair_into(hasher: &mut Xxh3, name: &[u8], value: &[u8]) {
    hasher.update(&(name.len() as u32).to_le_bytes());
    hasher.update(name);
    hasher.update(&(value.len() as u32).to_le_bytes());
    hasher.update(value);
}

/// Lookup a label value by name (works on both sorted and unsorted label vectors; last-wins on duplicates).
#[inline]
pub fn get_label<'a>(labels: &'a [Label], name: &str) -> Option<&'a str> {
    labels
        .iter()
        .rev()
        .find(|l| l.name == name)
        .filter(|l| !l.value.is_empty())
        .map(|l| l.value.as_str())
}

/// Return the `__name__` label value if present and non-empty.
#[inline]
pub fn metric_name(labels: &[Label]) -> Option<&str> {
    get_label(labels, "__name__")
}

/// Fast `__name__` lookup on an already-canonical (strictly sorted, non-empty) label slice.
///
/// O(1) when all label names are standard lowercase ASCII (`'_' < 'a'`), O(log L) otherwise.
#[inline]
pub fn metric_name_canonical(labels: &[Label]) -> Option<&str> {
    if let Some(first) = labels.first()
        && first.name == "__name__"
    {
        return Some(first.value.as_str());
    }
    labels
        .binary_search_by(|l| l.name.as_str().cmp("__name__"))
        .ok()
        .map(|idx| labels[idx].value.as_str())
}

/// Insert or update a label. Setting `value` to an empty string deletes the label.
pub fn set_label(labels: &mut Vec<Label>, name: impl Into<String>, value: impl Into<String>) {
    let name = name.into();
    let value = value.into();
    if name.is_empty() {
        return;
    }
    if value.is_empty() {
        labels.retain(|l| l.name != name);
        return;
    }
    // Remove any earlier duplicates and update/append.
    let mut updated = false;
    labels.retain_mut(|l| {
        if l.name == name {
            if !updated {
                l.value.clone_from(&value);
                updated = true;
                true
            } else {
                false
            }
        } else {
            true
        }
    });
    if !updated {
        labels.push(Label { name, value });
    }
}

/// Borrowed-slice variant of [`set_label`] that avoids allocating `String`s when updating
/// an existing label in place.
pub fn set_label_str(labels: &mut Vec<Label>, name: &str, value: &str) {
    if name.is_empty() {
        return;
    }
    if value.is_empty() {
        labels.retain(|l| l.name != name);
        return;
    }
    let mut updated = false;
    labels.retain_mut(|l| {
        if l.name == name {
            if !updated {
                l.value.clear();
                l.value.push_str(value);
                updated = true;
                true
            } else {
                false
            }
        } else {
            true
        }
    });
    if !updated {
        labels.push(Label {
            name: name.to_owned(),
            value: value.to_owned(),
        });
    }
}

/// Remove all labels with the given `name`. Returns `true` if any were removed.
pub fn remove_label(labels: &mut Vec<Label>, name: &str) -> bool {
    let before = labels.len();
    labels.retain(|l| l.name != name);
    labels.len() != before
}

/// Merge external labels into `labels` without overriding existing labels (unless `override_existing` is `true`).
pub fn apply_external_labels(
    labels: &mut Vec<Label>,
    external_labels: &BTreeMap<String, String>,
    override_existing: bool,
) {
    if external_labels.is_empty() {
        return;
    }
    if is_canonical(labels) {
        labels.reserve(external_labels.len());
        for (k, v) in external_labels {
            if k.is_empty() || v.is_empty() {
                continue;
            }
            match labels.binary_search_by(|l| l.name.as_str().cmp(k.as_str())) {
                Ok(pos) => {
                    if override_existing {
                        labels[pos].value.clone_from(v);
                    }
                }
                Err(pos) => {
                    labels.insert(
                        pos,
                        Label {
                            name: k.clone(),
                            value: v.clone(),
                        },
                    );
                }
            }
        }
        return;
    }
    for (k, v) in external_labels {
        if v.is_empty() {
            continue;
        }
        if override_existing || get_label(labels, k).is_none() {
            set_label_str(labels, k.as_str(), v.as_str());
        }
    }
    normalize_labels(labels);
}

#[cfg(test)]
mod tests {
    use super::*;
    use zm_core::prop::Rng;

    #[test]
    fn stale_nan_bit_exact() {
        assert_eq!(STALE_NAN.to_bits(), 0x7ff0_0000_0000_0002);
        assert!(STALE_NAN.is_nan());
        assert!(is_stale_nan(STALE_NAN));
        assert!(!is_stale_nan(f64::NAN));
        assert!(!is_stale_nan(0.0));
        assert!(!is_stale_nan(-0.0));
    }

    #[test]
    fn normalize_and_fingerprint_canonical_invariants() {
        let mut a = vec![
            Label::new("z", "1"),
            Label::new("__name__", "http_requests_total"),
            Label::new("a", "old"),
            Label::new("a", "new"),
            Label::new("empty", ""),
            Label::new("", "orphan"),
        ];
        let fp_before = fingerprint(&a);
        normalize_labels(&mut a);
        assert_eq!(
            a,
            vec![
                Label::new("__name__", "http_requests_total"),
                Label::new("a", "new"),
                Label::new("z", "1"),
            ]
        );
        assert_eq!(fp_before, fingerprint(&a));

        // Setting a duplicate name to empty removes the label (last-wins).
        let mut b = vec![Label::new("k", "v"), Label::new("k", "")];
        let fp_empty_b = fingerprint(&b);
        normalize_labels(&mut b);
        assert!(b.is_empty());
        assert_eq!(fp_empty_b, fingerprint(&b));
    }

    #[test]
    fn fingerprint_collision_free_across_boundaries() {
        let a = vec![Label::new("a", "bc")];
        let b = vec![Label::new("ab", "c")];
        assert_ne!(fingerprint(&a), fingerprint(&b));
    }

    #[test]
    fn prop_fingerprint_permutation_invariant() {
        let mut rng = Rng::new(Rng::seed_for("model_fingerprint_perm"));
        for _ in 0..200 {
            let pairs = rng.label_set(6);
            let mut canonical: Vec<Label> =
                pairs.into_iter().map(|(k, v)| Label::new(k, v)).collect();
            normalize_labels(&mut canonical);
            let expected_fp = fingerprint(&canonical);

            let mut shuffled = canonical.clone();
            for i in (1..shuffled.len()).rev() {
                let j = rng.next_usize(i + 1);
                shuffled.swap(i, j);
            }
            assert_eq!(fingerprint(&shuffled), expected_fp);
            normalize_labels(&mut shuffled);
            assert_eq!(shuffled, canonical);
        }
    }

    #[test]
    fn estimate_bytes_scales_with_payload() {
        let mut batch = AgentBatch::new();
        let empty = batch.estimate_bytes();
        batch.samples.push(SeriesSample {
            labels: vec![Label::new("__name__", "up"), Label::new("job", "node")],
            value: 1.0,
            ts_ms: 1000,
            start_ts_ms: 0,
        });
        assert!(batch.estimate_bytes() > empty);
        assert_eq!(batch.observation_count(), 1);
    }

    #[test]
    fn fingerprint_canonical_matches_streaming_short_and_long() {
        let short = vec![
            Label::new("__name__", "http_requests_total"),
            Label::new("job", "api"),
            Label::new("status", "200"),
        ];
        let mut hasher_short = Xxh3::new();
        for l in &short {
            hash_pair_into(&mut hasher_short, l.name.as_bytes(), l.value.as_bytes());
        }
        assert_eq!(fingerprint_canonical(&short), hasher_short.digest());
        assert_eq!(fingerprint(&short), hasher_short.digest());

        // > 512 bytes forces spill from stack buffer to streaming Xxh3.
        let mut long = Vec::new();
        for i in 0..32 {
            long.push(Label::new(
                format!("label_{i:02}"),
                format!("value_padding_for_long_series_fingerprint_{i:04}"),
            ));
        }
        normalize_labels(&mut long);
        let mut hasher_long = Xxh3::new();
        for l in &long {
            hash_pair_into(&mut hasher_long, l.name.as_bytes(), l.value.as_bytes());
        }
        assert_eq!(fingerprint_canonical(&long), hasher_long.digest());
        assert_eq!(fingerprint(&long), hasher_long.digest());
    }

    #[test]
    fn flat_batch_fingerprint_and_merge_parity() {
        let mut flat = FlatBatch::with_capacity(256, 16, 4);
        let s1 = SeriesSample {
            labels: vec![
                Label::new("z", "1"),
                Label::new("__name__", "http_requests_total"),
                Label::new("job", "scraped_job"),
            ],
            value: 42.0,
            ts_ms: 1000,
            start_ts_ms: 500,
        };
        flat.push_legacy_sample(&s1);
        assert_eq!(flat.len(), 1);
        assert_eq!(flat.sample_fingerprint(0), fingerprint(&s1.labels));

        let target = vec![
            Label::new("instance", "10.0.0.1:9100"),
            Label::new("job", "target_job"),
        ];
        flat.merge_target_labels_batch(&target, false);
        assert_eq!(flat.get_label(0, "job"), Some("target_job"));
        assert_eq!(flat.get_label(0, "exported_job"), Some("scraped_job"));
        assert_eq!(flat.get_label(0, "instance"), Some("10.0.0.1:9100"));

        let mut ext = BTreeMap::new();
        ext.insert("cluster".into(), "prod".into());
        ext.insert("job".into(), "should_not_override".into());
        flat.apply_external_labels_batch(&ext, false);
        assert_eq!(flat.get_label(0, "cluster"), Some("prod"));
        assert_eq!(flat.get_label(0, "job"), Some("target_job"));

        let mat = flat.to_legacy_sample(0).unwrap();
        assert_eq!(flat.sample_fingerprint(0), fingerprint(&mat.labels));
    }
}
