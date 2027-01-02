//! Compact internal time-series data model for `zeroagent`.

use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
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
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AgentBatch {
    pub samples: Vec<SeriesSample>,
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
            && self.histograms.is_empty()
            && self.exemplars.is_empty()
            && self.metadata.is_empty()
    }

    /// Total number of time-series observations (samples + histograms + exemplars).
    #[inline]
    pub fn observation_count(&self) -> usize {
        self.samples.len() + self.histograms.len() + self.exemplars.len()
    }

    /// Total number of entries including metadata.
    #[inline]
    pub fn total_items(&self) -> usize {
        self.observation_count() + self.metadata.len()
    }

    /// Rough heap + stack byte footprint used for block sizing and backpressure accounting.
    pub fn estimate_bytes(&self) -> usize {
        let mut total = size_of::<Self>();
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
        self.histograms.append(&mut other.histograms);
        self.exemplars.append(&mut other.exemplars);
        self.metadata.append(&mut other.metadata);
    }

    pub fn clear(&mut self) {
        self.samples.clear();
        self.histograms.clear();
        self.exemplars.clear();
        self.metadata.clear();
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
                hash_pair(&mut hasher, rem.name.as_bytes(), rem.value.as_bytes());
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
            hash_pair(
                &mut hasher,
                labels[idx].name.as_bytes(),
                labels[idx].value.as_bytes(),
            );
        }
    }
    hasher.digest()
}

#[inline]
fn hash_pair(hasher: &mut Xxh3, name: &[u8], value: &[u8]) {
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

/// Remove all labels with the given `name`. Returns `true` if any were removed.
pub fn remove_label(labels: &mut Vec<Label>, name: &str) -> bool {
    let before = labels.len();
    labels.retain(|l| l.name != name);
    labels.len() != before
}

/// Merge external labels into `labels` without overriding existing labels (unless `override_existing` is `true`).
pub fn apply_external_labels(
    labels: &mut Vec<Label>,
    external_labels: &std::collections::BTreeMap<String, String>,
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
            set_label(labels, k.as_str(), v.as_str());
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
            hash_pair(&mut hasher_short, l.name.as_bytes(), l.value.as_bytes());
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
            hash_pair(&mut hasher_long, l.name.as_bytes(), l.value.as_bytes());
        }
        assert_eq!(fingerprint_canonical(&long), hasher_long.digest());
        assert_eq!(fingerprint(&long), hasher_long.digest());
    }
}
