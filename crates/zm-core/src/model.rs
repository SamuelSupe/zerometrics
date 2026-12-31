use std::{
    hash::{BuildHasher, Hasher},
    str,
};

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

#[derive(Debug, Clone, Copy, thiserror::Error, serde::Serialize, serde::Deserialize)]
pub enum SelectionLimit {
    #[error("query selection exceeds memory limit")]
    Memory,
    #[error("query exceeds series limit of {0}")]
    Series(usize),
}

pub const NAME: &str = "__name__";
pub const MAX_LABELS: usize = 256;
pub const MAX_SERIES_BYTES: usize = u16::MAX as usize;
pub const MAX_PAYLOAD: usize = 4 * 1024 * 1024;
pub const MAX_POINTS: usize = 1_000_000;
/// Two high bits are flags. The largest remaining value is a WAL run marker.
pub const MAX_SERIES: usize = (1 << 30) - 1;
pub type Labels<'a> = SmallVec<[(&'a str, &'a str); 12]>;
pub type SeriesId = u32;

#[inline]
pub fn fingerprint(key: &[u8]) -> u64 {
    let mut h = foldhash::fast::FixedState::default().build_hasher();
    h.write(key);
    h.finish()
}

/// Each label has two little-endian u16 lengths followed by its name and value.
/// Empty label values are absent in PromQL. Sorting is bytewise, independent of locale.
pub fn encode_key(labels: &mut [(&str, &str)], dest: &mut Vec<u8>) -> Result<()> {
    ensure!(
        !labels.is_empty() && labels.len() <= MAX_LABELS,
        "invalid number of labels"
    );
    if !labels.windows(2).all(|p| p[0].0 < p[1].0) {
        labels.sort_unstable_by(|a, b| a.0.cmp(b.0));
    }
    encode_ordered(
        labels.iter().map(|(k, v)| (k.as_bytes(), v.as_bytes())),
        dest,
    )
}

fn encode_ordered<'a>(
    labels: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    dest: &mut Vec<u8>,
) -> Result<()> {
    let start = dest.len();
    let mut name = false;
    let mut prev: &[u8] = b"";
    for (k, v) in labels {
        ensure!(k > prev, "empty, unsorted or duplicate label name");
        prev = k;
        if v.is_empty() {
            // This name will be absent from the canonical key and cannot
            // be checked by the subsequent whole-key UTF-8 validation.
            str::from_utf8(k)?;
            continue;
        }
        name |= k == NAME.as_bytes();
        ensure!(
            dest.len() - start + 4 + k.len() + v.len() <= MAX_SERIES_BYTES,
            "label set exceeds 65535 bytes"
        );
        dest.extend_from_slice(&(k.len() as u16).to_le_bytes());
        dest.extend_from_slice(&(v.len() as u16).to_le_bytes());
        dest.extend_from_slice(k);
        dest.extend_from_slice(v);
    }
    ensure!(name, "missing metric name");
    Ok(())
}

pub fn check_key(key: &[u8]) -> Result<()> {
    validate_key(key, crate::kernel::ascii(key))
}

fn validate_key(mut key: &[u8], ascii: bool) -> Result<()> {
    ensure!(key.len() <= MAX_SERIES_BYTES, "oversized series");
    let mut last = &b""[..];
    let mut metric = false;
    let mut labels = 0;
    while !key.is_empty() {
        ensure!(key.len() >= 4, "truncated label header");
        let (a, b) = lengths(key);
        ensure!(
            a > 0 && b > 0 && key.len() >= 4 + a + b,
            "invalid label length"
        );
        let k = &key[4..4 + a];
        if !ascii {
            str::from_utf8(k)?;
            str::from_utf8(&key[4 + a..4 + a + b])?;
        }
        ensure!(last < k, "unsorted or duplicate labels");
        last = k;
        metric |= k == NAME.as_bytes();
        labels += 1;
        key = &key[4 + a + b..];
    }
    ensure!(metric && labels <= MAX_LABELS, "invalid persisted series");
    Ok(())
}

#[inline]
fn lengths(s: &[u8]) -> (usize, usize) {
    (
        u16::from_le_bytes([s[0], s[1]]) as usize,
        u16::from_le_bytes([s[2], s[3]]) as usize,
    )
}

/// Only used on canonical keys built by encode_key or validated at the disk boundary.
pub fn labels(key: &[u8]) -> impl Iterator<Item = (&str, &str)> {
    label_bytes(key).map(|(k, v)| {
        (
            str::from_utf8(k).expect("validated key"),
            str::from_utf8(v).expect("validated value"),
        )
    })
}

pub fn label_bytes(mut key: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    std::iter::from_fn(move || {
        if key.len() < 4 {
            return None;
        }
        let (a, b) = lengths(key);
        let end = 4usize.checked_add(a)?.checked_add(b)?;
        if end > key.len() {
            return None;
        }
        let k = &key[4..4 + a];
        let v = &key[4 + a..end];
        key = &key[end..];
        Some((k, v))
    })
}

pub fn label<'a>(key: &'a [u8], name: &str) -> &'a str {
    labels(key)
        .find_map(|(k, v)| (k == name).then_some(v))
        .unwrap_or("")
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum MetricKind {
    #[default]
    Unknown,
    Counter,
    Gauge,
    Histogram,
    GaugeHistogram,
    Summary,
    Info,
    StateSet,
}

impl MetricKind {
    pub fn from_wire(n: i32) -> Self {
        match n {
            1 => Self::Counter,
            2 => Self::Gauge,
            3 => Self::Histogram,
            4 => Self::GaugeHistogram,
            5 => Self::Summary,
            6 => Self::Info,
            7 => Self::StateSet,
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Metadata {
    #[serde(rename = "type")]
    pub kind: MetricKind,
    pub help: String,
    pub unit: String,
}

pub const HISTOGRAM: u8 = 1;
pub const DELTA: u8 = 2;
pub const DETAIL_HEADER: usize = 13;

/// Most samples are exactly two words. Only histograms, deltas and precise OTLP
/// times need a side record. Keeping raw bits is essential for stale markers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct SampleRef<'a> {
    pub ts: i64,
    pub bits: u64,
    pub detail: &'a [u8],
}

impl<'a> SampleRef<'a> {
    pub fn float(ts: i64, value: f64) -> Self {
        Self {
            ts,
            bits: value.to_bits(),
            detail: &[],
        }
    }
    #[inline]
    pub fn flags(self) -> u8 {
        self.detail.first().copied().unwrap_or(0)
    }
    pub fn start_ns(self) -> u64 {
        if self.detail.len() < DETAIL_HEADER {
            0
        } else {
            u64::from_le_bytes(self.detail[1..9].try_into().unwrap())
        }
    }
    pub fn end_ns(self) -> i128 {
        let sub = if self.detail.len() < DETAIL_HEADER {
            0
        } else {
            u32::from_le_bytes(self.detail[9..13].try_into().unwrap())
        };
        self.ts as i128 * 1_000_000 + sub as i128
    }
    pub fn histogram(self) -> Option<&'a [u8]> {
        (self.flags() & HISTOGRAM != 0 && self.detail.len() >= DETAIL_HEADER)
            .then(|| &self.detail[DETAIL_HEADER..])
    }
    pub fn is_delta(self) -> bool {
        self.flags() & DELTA != 0
    }
    pub fn to_owned(self) -> Point {
        Point {
            ts: self.ts,
            bits: self.bits,
            detail: self.detail.into(),
        }
    }
}

pub fn check_detail(detail: &[u8]) -> Result<()> {
    if detail.is_empty() {
        return Ok(());
    }
    ensure!(
        (DETAIL_HEADER..=MAX_PAYLOAD).contains(&detail.len()),
        "bad sample payload"
    );
    ensure!(
        detail[0] & !(HISTOGRAM | DELTA) == 0,
        "unknown sample flags"
    );
    ensure!(
        (detail[0] & HISTOGRAM != 0) == (detail.len() > DETAIL_HEADER),
        "bad histogram payload"
    );
    ensure!(
        u32::from_le_bytes(detail[9..13].try_into().unwrap()) < 1_000_000,
        "bad timestamp fraction"
    );
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[repr(C)]
pub struct Point {
    pub ts: i64,
    pub bits: u64,
    pub detail: Box<[u8]>,
}

impl Point {
    pub fn as_ref(&self) -> SampleRef<'_> {
        SampleRef {
            ts: self.ts,
            bits: self.bits,
            detail: &self.detail,
        }
    }
    pub fn value(&self) -> f64 {
        f64::from_bits(self.bits)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct Key {
    pub hash: u64,
    off: u32,
    len: u32,
}

impl Key {
    pub fn resolved(self) -> Option<SeriesId> {
        (self.len == 0).then_some(self.off)
    }
    #[cfg(zero_native)]
    pub(crate) fn words(self) -> [u64; 2] {
        [self.hash, u64::from(self.off) | (u64::from(self.len) << 32)]
    }
}

#[derive(Clone, Copy)]
#[repr(C)]
pub struct Input {
    pub key: Key,
    pub ts: i64,
    pub bits: u64,
    offset: u32,
    len: u32,
}

impl Input {
    pub fn resolved(id: SeriesId, ts: i64, bits: u64) -> Self {
        Self {
            key: Key {
                hash: 0,
                off: id,
                len: 0,
            },
            ts,
            bits,
            offset: 0,
            len: 0,
        }
    }

    #[inline]
    pub fn plain_at(&self, id: SeriesId, ts: i64) -> bool {
        self.key.resolved() == Some(id) && self.ts == ts && self.len == 0
    }
}

#[cfg(zero_native)]
const _: () = {
    use std::mem::offset_of;
    assert!(size_of::<Input>() == 40 && offset_of!(Input, key) == 0);
    assert!(size_of::<Key>() == 16 && offset_of!(Key, hash) == 0);
    assert!(offset_of!(Key, off) == 8 && offset_of!(Key, len) == 12);
    assert!(offset_of!(Input, ts) == 16 && offset_of!(Input, bits) == 24);
    assert!(offset_of!(Input, offset) == 32 && offset_of!(Input, len) == 36);
};

#[derive(Default)]
pub struct Batch {
    pub(crate) arena: Vec<u8>,
    pub points: Vec<Input>,
    /// Each range is one OTLP Summary input represented by several series.
    pub summaries: Vec<std::ops::Range<usize>>,
    pub metadata: hashbrown::HashMap<String, Metadata>,
}

impl Batch {
    pub fn with_capacity(n: usize) -> Self {
        let n = n.min(MAX_POINTS);
        Self {
            arena: Vec::with_capacity(n * 80),
            points: Vec::with_capacity(n),
            ..Default::default()
        }
    }
    pub fn len(&self) -> usize {
        self.points.len()
    }
    pub fn is_empty(&self) -> bool {
        self.points.is_empty() && self.metadata.is_empty()
    }
    pub fn byte_size(&self) -> usize {
        self.arena.capacity()
            + self.points.capacity() * size_of::<Input>()
            + self.summaries.capacity() * size_of::<std::ops::Range<usize>>()
            + self.metadata.capacity() * size_of::<(String, Metadata)>()
            + self
                .metadata
                .iter()
                .map(|(name, m)| name.capacity() + m.help.capacity() + m.unit.capacity())
                .sum::<usize>()
    }
    /// Upper bound for a single submission's sample log and dictionary
    /// frames, even if every label set is new and JSON escapes every byte.
    pub fn journal_bound(&self) -> usize {
        let metadata = self.metadata.iter().fold(0usize, |acc, (name, m)| {
            let text = name
                .len()
                .saturating_add(m.help.len())
                .saturating_add(m.unit.len());
            acc.saturating_add(128usize.saturating_add(text.saturating_mul(6)))
        });
        self.arena.len().saturating_add(
            self.points
                .len()
                .saturating_mul(24)
                .max(self.points.len().saturating_mul(2).saturating_add(metadata)),
        )
    }
    pub fn key(&mut self, labels: &mut [(&str, &str)]) -> Result<Key> {
        let off = u32::try_from(self.arena.len())?;
        if let Err(e) = encode_key(labels, &mut self.arena) {
            self.arena.truncate(off as usize);
            return Err(e);
        }
        Ok(self.finish_key(off))
    }
    /// Borrowed Remote Write names and values. Non-canonical wire order
    /// returns None so the caller can use its general protobuf decoder.
    pub fn wire_key(&mut self, labels: &[(&[u8], &[u8])]) -> Option<Key> {
        if labels.is_empty() || labels.len() > MAX_LABELS {
            return None;
        }
        let off = u32::try_from(self.arena.len()).ok()?;
        if encode_ordered(labels.iter().copied(), &mut self.arena).is_err() {
            self.arena.truncate(off as usize);
            return None;
        }
        let encoded = &self.arena[off as usize..];
        if !crate::kernel::ascii(encoded) && validate_key(encoded, false).is_err() {
            self.arena.truncate(off as usize);
            return None;
        }
        Some(self.finish_key(off))
    }
    pub fn canonical_key(&mut self, bytes: &[u8]) -> Result<Key> {
        check_key(bytes)?;
        let off = u32::try_from(self.arena.len())?;
        self.arena.extend_from_slice(bytes);
        Ok(self.finish_key(off))
    }

    fn finish_key(&self, off: u32) -> Key {
        let data = &self.arena[off as usize..];
        Key {
            hash: fingerprint(data),
            off,
            len: data.len() as u32,
        }
    }
    pub fn key_bytes(&self, key: Key) -> &[u8] {
        &self.arena[key.off as usize..][..key.len as usize]
    }
    /// Do independent dictionary probes in the request workers. Series IDs are
    /// append-only and never recycled while a database is open. Misses always
    /// get rechecked in commit order by the single dictionary writer.
    pub fn resolve(&mut self, cat: &crate::catalog::Catalog) {
        if self.arena.is_empty() {
            // An indexed WAL batch already uses local dictionary IDs.
            return;
        }
        let mut prior = None;
        let mut consecutive = false;
        let mut hits = 0;
        for (i, p) in self.points.iter_mut().enumerate() {
            if i == 32 && hits == 0 {
                break;
            }
            let key = p.key;
            let id = if let Some((off, id)) = prior
                && off == key.off
            {
                id
            } else {
                let bytes = &self.arena[key.off as usize..][..key.len as usize];
                // A scraper often sends the same sequence on every pass.
                // Once two IDs are consecutive, check the next key directly.
                // Neither a predicted ID nor a hash is proof of identity.
                let next = prior.and_then(|(_, id): (u32, SeriesId)| id.checked_add(1));
                let predicted = next.filter(|&id| {
                    consecutive && (id as usize) < cat.len() && cat.key_equals(id, bytes)
                });
                let Some(id) = predicted.or_else(|| cat.find(key.hash, bytes)) else {
                    consecutive = false;
                    continue;
                };
                consecutive = next == Some(id);
                prior = Some((key.off, id));
                id
            };
            p.key.len = 0;
            p.key.off = id;
            hits += 1;
        }
    }
    /// Only for committed log entries whose IDs have already been checked
    /// against this shard's published dictionary. No labels or new series.
    pub fn reset_resolved(&mut self) -> &mut Vec<Input> {
        self.arena.clear();
        self.summaries.clear();
        self.metadata.clear();
        self.points.clear();
        &mut self.points
    }

    pub fn replace_resolved(&mut self, points: impl Iterator<Item = (SeriesId, i64, u64)>) {
        self.reset_resolved()
            .extend(points.map(|(id, ts, bits)| Input::resolved(id, ts, bits)));
    }
    pub fn sample(&self, p: &Input) -> SampleRef<'_> {
        SampleRef {
            ts: p.ts,
            bits: p.bits,
            detail: &self.arena[p.offset as usize..][..p.len as usize],
        }
    }
    pub fn push(&mut self, key: Key, sample: SampleRef<'_>) -> Result<()> {
        ensure!(self.len() < MAX_POINTS, "too many samples");
        check_detail(sample.detail)?;
        let offset = u32::try_from(self.arena.len())?;
        self.arena.extend_from_slice(sample.detail);
        self.points.push(Input {
            key,
            ts: sample.ts,
            bits: sample.bits,
            offset,
            len: sample.detail.len() as u32,
        });
        Ok(())
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "the wire fields are appended directly into a shared arena"
    )]
    pub fn push_timed(
        &mut self,
        key: Key,
        ts: i64,
        value: f64,
        start_ns: u64,
        sub_ns: u32,
        flags: u8,
        hist: &[u8],
    ) -> Result<()> {
        if start_ns == 0 && sub_ns == 0 && flags == 0 && hist.is_empty() {
            return self.push(key, SampleRef::float(ts, value));
        }
        ensure!(self.len() < MAX_POINTS, "too many samples");
        let detail_len = DETAIL_HEADER
            .checked_add(hist.len())
            .filter(|&n| n <= MAX_PAYLOAD)
            .ok_or_else(|| anyhow::anyhow!("bad sample payload"))?;
        ensure!(flags & !(HISTOGRAM | DELTA) == 0, "unknown sample flags");
        ensure!(
            (flags & HISTOGRAM != 0) == !hist.is_empty(),
            "bad histogram payload"
        );
        ensure!(sub_ns < 1_000_000, "bad timestamp fraction");
        let offset = u32::try_from(self.arena.len())?;
        self.arena.reserve(detail_len);
        self.arena.push(flags);
        self.arena.extend_from_slice(&start_ns.to_le_bytes());
        self.arena.extend_from_slice(&sub_ns.to_le_bytes());
        self.arena.extend_from_slice(hist);
        self.points.push(Input {
            key,
            ts,
            bits: value.to_bits(),
            offset,
            len: detail_len as u32,
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_labels_preserve_boundaries_and_utf8() {
        let mut batch = Batch::default();
        let a = batch
            .key(&mut [("区", "a,="), (NAME, "up"), ("empty", "")])
            .unwrap();
        let b = batch.key(&mut [(NAME, "up"), ("区", "a,=")]).unwrap();
        assert_eq!(batch.key_bytes(a), batch.key_bytes(b));
        check_key(batch.key_bytes(a)).unwrap();
        assert_eq!(label(batch.key_bytes(a), "区"), "a,=");
        assert!(batch.key(&mut [(NAME, "a"), (NAME, "b")]).is_err());
        assert!(batch.key(&mut [("host", "a")]).is_err());
    }
    #[test]
    fn delta_identity_retains_nanoseconds() {
        let mut batch = Batch::default();
        let key = batch.key(&mut [(NAME, "events_total")]).unwrap();
        batch
            .push_timed(key, 123, 10., 122000044, 234, DELTA, &[])
            .unwrap();
        let sample = batch.sample(&batch.points[0]);
        assert_eq!(sample.end_ns(), 123000234);
        assert_eq!(sample.start_ns(), 122000044);
    }
    #[test]
    fn push_timed_rejects_invalid_detail_without_leaking_arena() {
        let mut batch = Batch::default();
        let key = batch.key(&mut [(NAME, "m")]).unwrap();
        let before = batch.arena.len();
        assert!(batch.push_timed(key, 1, 1.0, 0, 1_000_000, 0, &[]).is_err());
        assert_eq!(batch.arena.len(), before);
        assert!(batch.push_timed(key, 1, 1.0, 0, 0, HISTOGRAM, &[]).is_err());
        assert_eq!(batch.arena.len(), before);
        assert!(batch.push_timed(key, 1, 1.0, 0, 0, 0x80, &[]).is_err());
        assert_eq!(batch.arena.len(), before);
        assert!(batch.points.is_empty());
    }
    #[test]
    fn malformed_detail_and_key_slices_do_not_panic() {
        let short = SampleRef {
            ts: 100,
            bits: 0,
            detail: &[HISTOGRAM, 1, 2],
        };
        assert_eq!(short.start_ns(), 0);
        assert_eq!(short.end_ns(), 100_000_000);
        assert_eq!(short.histogram(), None);
        assert_eq!(label_bytes(&[1, 0, 1]).count(), 0);
        assert_eq!(label_bytes(&[0xff, 0xff, 0xff, 0xff, 1, 2]).count(), 0);
    }
}
