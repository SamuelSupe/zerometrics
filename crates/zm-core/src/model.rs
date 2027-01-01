use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::hash::{BuildHasher, Hasher};
use std::str;

#[derive(Debug, Clone, Copy, thiserror::Error, Serialize, Deserialize)]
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
/// Two high bits are flags; largest remaining value is a WAL run marker.
pub const MAX_SERIES: usize = (1 << 30) - 1;
pub const HISTOGRAM: u8 = 1;
pub const DELTA: u8 = 2;
pub const DETAIL_HEADER: usize = 13;
pub type Labels<'a> = SmallVec<[(&'a str, &'a str); 12]>;
pub type SeriesId = u32;

#[inline]
pub fn fingerprint(key: &[u8]) -> u64 {
    let mut h = foldhash::fast::FixedState::default().build_hasher();
    h.write(key);
    h.finish()
}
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
    let (start, mut name, mut prev) = (dest.len(), false, &b""[..]);
    for (k, v) in labels {
        ensure!(k > prev, "empty, unsorted or duplicate label name");
        prev = k;
        if v.is_empty() {
            str::from_utf8(k)?;
            continue;
        }
        name |= k == NAME.as_bytes();
        let next = dest.len() - start + 4 + k.len() + v.len();
        ensure!(next <= MAX_SERIES_BYTES, "label set exceeds 65535 bytes");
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
    let (mut last, mut metric, mut labels) = (&b""[..], false, 0);
    while !key.is_empty() {
        ensure!(key.len() >= 4, "truncated label header");
        let (a, b) = lengths(key);
        ensure!(
            a > 0 && b > 0 && key.len() >= 4 + a + b,
            "invalid label length"
        );
        let (k, v) = (&key[4..4 + a], &key[4 + a..4 + a + b]);
        if !ascii {
            str::from_utf8(k)?;
            str::from_utf8(v)?;
        }
        ensure!(last < k, "unsorted or duplicate labels");
        metric |= k == NAME.as_bytes();
        (last, labels, key) = (k, labels + 1, &key[4 + a + b..]);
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
pub fn labels(key: &[u8]) -> impl Iterator<Item = (&str, &str)> {
    label_bytes(key).map(|(k, v)| (str::from_utf8(k).unwrap(), str::from_utf8(v).unwrap()))
}
pub fn label_bytes(mut key: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
    std::iter::from_fn(move || {
        let (a, b) = (key.len() >= 4).then(|| lengths(key))?;
        let end = 4usize.checked_add(a)?.checked_add(b)?;
        let head = key.get(..end)?;
        key = &key[end..];
        Some((&head[4..4 + a], &head[4 + a..end]))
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
        self.detail
            .get(1..9)
            .map_or(0, |b| u64::from_le_bytes(b.try_into().unwrap()))
    }
    pub fn end_ns(self) -> i128 {
        let sub = self
            .detail
            .get(9..13)
            .map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap()));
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

fn check_detail_parts(flags: u8, sub_ns: u32, hist_len: usize) -> Result<usize> {
    let len = DETAIL_HEADER
        .checked_add(hist_len)
        .filter(|&n| n <= MAX_PAYLOAD)
        .ok_or_else(|| anyhow::anyhow!("bad sample payload"))?;
    ensure!(flags & !(HISTOGRAM | DELTA) == 0, "unknown sample flags");
    ensure!(
        (flags & HISTOGRAM != 0) == (hist_len > 0),
        "bad histogram payload"
    );
    ensure!(sub_ns < 1_000_000, "bad timestamp fraction");
    Ok(len)
}
pub fn check_detail(detail: &[u8]) -> Result<()> {
    if !detail.is_empty() {
        ensure!(detail.len() >= DETAIL_HEADER, "bad sample payload");
        let sub = u32::from_le_bytes(detail[9..13].try_into().unwrap());
        check_detail_parts(detail[0], sub, detail.len() - DETAIL_HEADER)?;
    }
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
    assert!(size_of::<Input>() == 40 && size_of::<Key>() == 16 && offset_of!(Input, key) == 0);
    assert!(offset_of!(Key, hash) == 0 && offset_of!(Key, off) == 8 && offset_of!(Key, len) == 12);
    assert!(offset_of!(Input, ts) == 16 && offset_of!(Input, bits) == 24);
    assert!(offset_of!(Input, offset) == 32 && offset_of!(Input, len) == 36);
};

#[derive(Default)]
pub struct Batch {
    pub(crate) arena: Vec<u8>,
    pub points: Vec<Input>,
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
        let m: usize = self
            .metadata
            .iter()
            .map(|(k, m)| k.capacity() + m.help.capacity() + m.unit.capacity())
            .sum();
        self.arena.capacity()
            + self.points.capacity() * size_of::<Input>()
            + self.summaries.capacity() * size_of::<std::ops::Range<usize>>()
            + self.metadata.capacity() * size_of::<(String, Metadata)>()
            + m
    }
    pub fn journal_bound(&self) -> usize {
        let meta = self.metadata.iter().fold(0usize, |a, (k, m)| {
            let t = k
                .len()
                .saturating_add(m.help.len())
                .saturating_add(m.unit.len());
            a.saturating_add(128usize.saturating_add(t.saturating_mul(6)))
        });
        self.arena
            .len()
            .saturating_add(self.points.len().saturating_mul(24))
            .saturating_add(meta)
    }
    pub fn key(&mut self, labels: &mut [(&str, &str)]) -> Result<Key> {
        let off = u32::try_from(self.arena.len())?;
        if let Err(e) = encode_key(labels, &mut self.arena) {
            self.arena.truncate(off as usize);
            return Err(e);
        }
        Ok(self.finish_key(off))
    }
    pub fn wire_key(&mut self, labels: &[(&[u8], &[u8])]) -> Option<Key> {
        let off = u32::try_from(self.arena.len())
            .ok()
            .filter(|_| (1..=MAX_LABELS).contains(&labels.len()))?;
        let ok = encode_ordered(labels.iter().copied(), &mut self.arena).is_ok()
            && (crate::kernel::ascii(&self.arena[off as usize..])
                || validate_key(&self.arena[off as usize..], false).is_ok());
        if !ok {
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
    pub fn resolve(&mut self, cat: &crate::catalog::Catalog) {
        if self.arena.is_empty() {
            return;
        }
        let (mut prior, mut consec, mut hits, mut unres) = (None::<(u32, SeriesId)>, false, 0, 0);
        for p in &mut self.points {
            if p.key.resolved().is_some() {
                consec = false;
                continue;
            }
            if unres == 32 && hits == 0 {
                break;
            }
            unres += 1;
            let k = p.key;
            let id = match prior {
                Some((off, id)) if off == k.off => id,
                _ => {
                    let b = &self.arena[k.off as usize..][..k.len as usize];
                    let next = prior.and_then(|(_, id)| id.checked_add(1));
                    let fast = next
                        .filter(|&id| consec && (id as usize) < cat.len() && cat.key_equals(id, b));
                    let Some(id) = fast.or_else(|| cat.find(k.hash, b)) else {
                        consec = false;
                        continue;
                    };
                    (consec, prior) = (next == Some(id), Some((k.off, id)));
                    id
                }
            };
            (p.key.len, p.key.off, hits) = (0, id, hits + 1);
        }
    }
    fn push_raw(
        &mut self,
        key: Key,
        ts: i64,
        bits: u64,
        len: usize,
        fill: impl FnOnce(&mut Vec<u8>),
    ) -> Result<()> {
        ensure!(self.len() < MAX_POINTS, "too many samples");
        let offset = u32::try_from(self.arena.len())?;
        fill(&mut self.arena);
        self.points.push(Input {
            key,
            ts,
            bits,
            offset,
            len: len as u32,
        });
        Ok(())
    }
    pub fn push(&mut self, key: Key, sample: SampleRef<'_>) -> Result<()> {
        check_detail(sample.detail)?;
        self.push_raw(key, sample.ts, sample.bits, sample.detail.len(), |a| {
            a.extend_from_slice(sample.detail)
        })
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "wire fields appended directly into shared arena"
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
        let len = check_detail_parts(flags, sub_ns, hist.len())?;
        self.push_raw(key, ts, value.to_bits(), len, |a| {
            a.reserve(len);
            a.push(flags);
            a.extend_from_slice(&start_ns.to_le_bytes());
            a.extend_from_slice(&sub_ns.to_le_bytes());
            a.extend_from_slice(hist);
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    impl Input {
        pub(crate) fn unresolved_for_test(off: u32, len: u32, ts: i64, bits: u64) -> Self {
            Self {
                key: Key { hash: 0, off, len },
                ts,
                bits,
                offset: 0,
                len: 0,
            }
        }
    }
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

    #[test]
    fn prop_batch_resolve_idempotent_and_preserves_preresolved() {
        use crate::{catalog::Catalog, prop};
        let mut cat = Catalog::default();
        let mut raw_keys = Vec::new();
        for i in 0..64 {
            let mut k = Vec::new();
            let h = format!("h{i}");
            encode_key(&mut [(NAME, "m"), ("host", &h)], &mut k).unwrap();
            cat.insert(fingerprint(&k), &k).unwrap();
            raw_keys.push(k);
        }
        // Each op: (is_preresolved, id_or_key_idx)
        prop::check(
            "batch_resolve_preserves_preresolved",
            256,
            |r| {
                r.vec(24, |r| {
                    let pre = r.bool();
                    // Deliberately include IDs equal to small arena offsets (0..256) and > arena.len()
                    let idx = if pre {
                        r.edge_u32()
                    } else {
                        r.next_usize(70) as u32
                    };
                    (pre, idx)
                })
            },
            |v| {
                prop::shrink_vec(v, |&(p, i)| {
                    prop::shrink_u64(u64::from(i))
                        .into_iter()
                        .map(move |x| (p, x as u32))
                        .collect()
                })
            },
            |ops| {
                let mut batch = Batch::default();
                let mut expected: Vec<Option<SeriesId>> = Vec::new();
                for &(pre, idx) in ops {
                    if pre {
                        batch
                            .points
                            .push(Input::resolved(idx, 1000, 1.0f64.to_bits()));
                        expected.push(Some(idx));
                    } else {
                        let k = if (idx as usize) < raw_keys.len() {
                            batch.canonical_key(&raw_keys[idx as usize]).unwrap()
                        } else {
                            let mut tmp = Vec::new();
                            encode_key(&mut [(NAME, "unknown"), ("k", &idx.to_string())], &mut tmp)
                                .unwrap();
                            batch.canonical_key(&tmp).unwrap()
                        };
                        batch.push(k, SampleRef::float(1000, 2.0)).unwrap();
                        expected.push(((idx as usize) < raw_keys.len()).then_some(idx));
                    }
                }
                batch.resolve(&cat);
                batch.resolve(&cat);
                for (i, (pt, want)) in batch.points.iter().zip(&expected).enumerate() {
                    if pt.key.resolved() != *want {
                        return Err(format!(
                            "point {i}: got {:?}, want {:?}",
                            pt.key.resolved(),
                            want
                        ));
                    }
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_journal_bound_includes_metadata_and_points() {
        use crate::prop;
        prop::check(
            "journal_bound_includes_metadata",
            256,
            |r| {
                let n_pts = r.next_usize(128);
                let metas = r.vec(8, |r| {
                    (r.utf8_string(16), r.utf8_string(32), r.utf8_string(8))
                });
                (n_pts, metas)
            },
            |&(n, ref m)| {
                let mut out = Vec::new();
                for sn in prop::shrink_u64(n as u64) {
                    out.push((sn as usize, m.clone()));
                }
                for sm in prop::shrink_vec(m, |_| vec![]) {
                    out.push((n, sm));
                }
                out
            },
            |(n_pts, metas)| {
                let mut batch = Batch::default();
                let key = batch.key(&mut [(NAME, "up")]).unwrap();
                for i in 0..*n_pts {
                    batch.push(key, SampleRef::float(i as i64, 1.0)).unwrap();
                }
                let mut meta_bound = 0usize;
                for (i, (name, help, unit)) in metas.iter().enumerate() {
                    let unique = format!("m{i}_{name}");
                    let text = unique.len() + help.len() + unit.len();
                    meta_bound += 128 + text * 6;
                    batch.metadata.insert(
                        unique,
                        Metadata {
                            kind: MetricKind::Counter,
                            help: help.clone(),
                            unit: unit.clone(),
                        },
                    );
                }
                let bound = batch.journal_bound();
                let needed = batch.arena.len() + batch.points.len() * 24 + meta_bound;
                if bound < needed {
                    return Err(format!("journal_bound={bound} < needed={needed}"));
                }
                Ok(())
            },
        );
    }
}
