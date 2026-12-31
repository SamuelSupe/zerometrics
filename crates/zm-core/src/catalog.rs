use anyhow::{Result, ensure};
use hashbrown::{HashMap, HashTable, hash_table::Entry};
use rayon::prelude::*;
use regex::Regex;
use roaring::RoaringBitmap;
use serde::Deserialize;
use smallvec::SmallVec;
use std::{borrow::Cow, cmp::Ordering, collections::BTreeMap, ops::ControlFlow, sync::Arc};

use crate::model::{self, Metadata, SeriesId};

mod arena;
mod index;
mod keys;
mod plan;
mod postings;
mod trigram;
mod values;

use arena::StringPool;
pub use index::IndexImage;
pub use keys::KeyBytes;
use keys::Keys;
pub use plan::{MatcherPlan, analyze_regex_plan, contains_bytes, normalize_re2_pattern};
pub use postings::Postings;
use trigram::TRIGRAM_THRESHOLD;
use values::LabelIndex;

const SMALL_IDS: usize = 128;
pub const ID_SHARDS: usize = 64;

/// Compact interned label name identifier (`0..label_name_count`).
pub type NameId = u32;
/// Compact globally interned label value identifier (`0..value_count`).
/// Two values are equal if and only if their `ValueId`s are equal.
pub type ValueId = u32;

#[inline]
pub fn id_shard_index(hash: u64) -> usize {
    (hash >> 58) as usize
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

/// Compact residual regex evaluation cache without an 8,192-entry thrashing cliff.
/// Uses a small uncapped `HashMap<ValueId, bool>` for narrow candidate bounds, a
/// direct 2-bit-per-`ValueId` bitset when global value cardinality is compact, or
/// a 2-bit-per-slot bitset indexed by label slot for minimal RAM.
enum ResidualCacheKind {
    Sparse(HashMap<ValueId, bool, foldhash::fast::RandomState>),
    DirectValueBits(Vec<u64>),
    LabelSlotBits(Vec<u64>),
}

struct ResidualMatcher<'a> {
    filter_idx: usize,
    op: u8,
    name_id: Option<NameId>,
    empty_result: bool,
    cache: ResidualCacheKind,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> ResidualMatcher<'a> {
    fn new(
        filter_idx: usize,
        op: u8,
        name_id: Option<NameId>,
        empty_result: bool,
        bound: usize,
        label_values: usize,
        global_values: usize,
    ) -> Self {
        let cache = if op <= 1 || name_id.is_none() || (bound < 4_096 && bound * 32 < label_values)
        {
            ResidualCacheKind::Sparse(HashMap::with_hasher(foldhash::fast::RandomState::default()))
        } else if global_values <= label_values.saturating_mul(4).max(65_536) {
            ResidualCacheKind::DirectValueBits(vec![0u64; global_values.div_ceil(32)])
        } else {
            ResidualCacheKind::LabelSlotBits(vec![0u64; label_values.div_ceil(32)])
        };
        Self {
            filter_idx,
            op,
            name_id,
            empty_result,
            cache,
            _marker: std::marker::PhantomData,
        }
    }

    #[inline]
    fn get_2bit(words: &[u64], idx: usize) -> u8 {
        let word = words[idx >> 5];
        ((word >> ((idx & 31) * 2)) & 3) as u8
    }

    #[inline]
    fn set_2bit(words: &mut [u64], idx: usize, val: bool) {
        let code: u64 = if val { 2 } else { 1 };
        words[idx >> 5] |= code << ((idx & 31) * 2);
    }

    #[inline]
    fn eval(
        &mut self,
        cat: &Catalog,
        series_id: SeriesId,
        regex_matches: &mut impl FnMut(usize, &str) -> bool,
    ) -> bool {
        let Some(nid) = self.name_id else {
            return self.empty_result;
        };
        let Some(vid) = cat.keys.label_value_id(series_id, nid) else {
            return self.empty_result;
        };
        match self.op {
            0 => false, // label is present & non-empty, cannot equal ""
            1 => true,  // label is present & non-empty, != ""
            _ => match &mut self.cache {
                ResidualCacheKind::Sparse(map) => {
                    if let Some(&res) = map.get(&vid) {
                        return res;
                    }
                    let res = regex_matches(self.filter_idx, cat.values.get_str(vid));
                    map.insert(vid, res);
                    res
                }
                ResidualCacheKind::DirectValueBits(words) => {
                    let idx = vid as usize;
                    let state = Self::get_2bit(words, idx);
                    if state != 0 {
                        return state == 2;
                    }
                    let res = regex_matches(self.filter_idx, cat.values.get_str(vid));
                    Self::set_2bit(words, idx, res);
                    res
                }
                ResidualCacheKind::LabelSlotBits(words) => {
                    let Some(slot) = cat.postings[nid as usize].slot_of(vid, &cat.values) else {
                        return regex_matches(self.filter_idx, cat.values.get_str(vid));
                    };
                    let idx = slot as usize;
                    let state = Self::get_2bit(words, idx);
                    if state != 0 {
                        return state == 2;
                    }
                    let res = regex_matches(self.filter_idx, cat.values.get_str(vid));
                    Self::set_2bit(words, idx, res);
                    res
                }
            },
        }
    }
}

enum MatchPlan<'a> {
    Empty,
    Eval {
        include: Vec<Cow<'a, Postings>>,
        exclude: Vec<Cow<'a, Postings>>,
        residual: Vec<ResidualMatcher<'a>>,
        bound: usize,
    },
}

pub struct Catalog {
    names: StringPool,
    values: StringPool,
    /// All interned `NameId`s kept in strict bytewise lexicographical order of label name.
    name_order: Vec<NameId>,
    keys: Keys,
    ids: Box<[HashTable<SeriesId>; ID_SHARDS]>,
    /// Per-label-name inverted index, directly indexed by `NameId`.
    postings: Vec<LabelIndex>,
    metric_name_id: Option<NameId>,
    type_name_id: Option<NameId>,
    unit_name_id: Option<NameId>,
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
            names: StringPool::with_capacity(64),
            values: StringPool::with_capacity(n.saturating_add(n / 2)),
            name_order: Vec::with_capacity(64),
            keys: Keys::with_capacity(n),
            ids,
            postings: Vec::with_capacity(64),
            metric_name_id: None,
            type_name_id: None,
            unit_name_id: None,
            key_crc: crc32fast::Hasher::new(),
            indexed_on_open: 0,
            index_attempt: std::sync::atomic::AtomicUsize::new(0),
            metadata: BTreeMap::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn from_restored_snapshot(
        names: StringPool,
        values: StringPool,
        name_order: Vec<NameId>,
        keys: Keys,
        ids: Box<[HashTable<SeriesId>; ID_SHARDS]>,
        postings: Vec<LabelIndex>,
        metric_name_id: Option<NameId>,
        type_name_id: Option<NameId>,
        unit_name_id: Option<NameId>,
        prefix_crc: u32,
        through: usize,
    ) -> Self {
        Self {
            names,
            values,
            name_order,
            keys,
            ids,
            postings,
            metric_name_id,
            type_name_id,
            unit_name_id,
            key_crc: crc32fast::Hasher::new_with_initial(prefix_crc),
            indexed_on_open: through,
            index_attempt: std::sync::atomic::AtomicUsize::new(through),
            metadata: BTreeMap::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    #[inline]
    pub fn find(&self, hash: u64, key: &[u8]) -> Option<SeriesId> {
        self.ids[id_shard_index(hash)]
            .find(hash, |id| {
                self.keys.equals(*id, &self.names, &self.values, key)
            })
            .copied()
    }

    #[inline]
    pub fn key_equals(&self, id: SeriesId, raw: &[u8]) -> bool {
        self.keys.equals(id, &self.names, &self.values, raw)
    }

    #[inline]
    pub fn key(&self, id: SeriesId) -> KeyBytes {
        self.keys.decode_small(id, &self.names, &self.values)
    }

    #[inline]
    pub fn key_into(&self, id: SeriesId, out: &mut Vec<u8>) {
        self.keys.decode_into(id, &self.names, &self.values, out);
    }

    #[inline]
    pub fn label(&self, id: SeriesId, name: &str) -> &str {
        let Some(nid) = self.names.get(name) else {
            return "";
        };
        let Some(vid) = self.keys.label_value_id(id, nid) else {
            return "";
        };
        self.values.get_str(vid)
    }

    // -------------------------------------------------------------------------
    // Public Read-Only `NameId` / `ValueId` Projection API (for P0.2 & P1)
    // -------------------------------------------------------------------------

    /// Resolve label name to its compact `NameId` (`0..names.len()`).
    #[inline]
    pub fn name_id(&self, name: &str) -> Option<NameId> {
        self.names.get(name)
    }

    /// Resolve `__name__` to its `NameId` if any series has been registered.
    #[inline]
    pub fn metric_name_id(&self) -> Option<NameId> {
        self.metric_name_id
    }

    /// Return the pre-validated UTF-8 label name for `id` (zero UTF-8 recheck).
    #[inline]
    pub fn name_str(&self, id: NameId) -> &str {
        self.names.get_str(id)
    }

    /// Resolve a label value string to its global `ValueId` (interned once across all labels).
    #[inline]
    pub fn value_id(&self, value: &str) -> Option<ValueId> {
        self.values.get(value)
    }

    /// Return the pre-validated UTF-8 label value for `id` (zero UTF-8 recheck).
    #[inline]
    pub fn value_str(&self, id: ValueId) -> &str {
        self.values.get_str(id)
    }

    /// Total distinct interned label values across the catalog (`ValueId` domain `0..value_count()`).
    #[inline]
    pub fn value_count(&self) -> usize {
        self.values.len()
    }

    /// Fast O(labels_per_series) single-label lookup returning `Option<ValueId>`.
    #[inline]
    pub fn series_label_value_id(&self, id: SeriesId, name: NameId) -> Option<ValueId> {
        self.keys.label_value_id(id, name)
    }

    /// Single-pass projection of multiple label names into `out` (`out.len() == names.len()`).
    #[inline]
    pub fn series_label_value_ids(
        &self,
        id: SeriesId,
        names: &[NameId],
        out: &mut [Option<ValueId>],
    ) {
        self.keys.label_value_ids(id, names, out);
    }

    /// Visit every `(NameId, ValueId)` pair on series `id` in canonical label-name byte order.
    #[inline]
    pub fn for_each_series_pair(&self, id: SeriesId, f: impl FnMut(NameId, ValueId)) {
        self.keys.for_each_pair(id, f);
    }

    /// Append all `(NameId, ValueId)` pairs of series `id` into `out` (clears `out` first),
    /// in canonical label-name byte order.
    #[inline]
    pub fn series_pairs_into(&self, id: SeriesId, out: &mut Vec<(NameId, ValueId)>) {
        out.clear();
        self.keys.for_each_pair(id, |nid, vid| out.push((nid, vid)));
    }

    /// Append all `(NameId, ValueId)` pairs of series `id` excluding `exclude` (and optionally
    /// `__name__`) into `out` (clears `out` first), in canonical label-name byte order.
    #[inline]
    pub fn series_pairs_without(
        &self,
        id: SeriesId,
        exclude: &[NameId],
        drop_name: bool,
        out: &mut Vec<(NameId, ValueId)>,
    ) {
        out.clear();
        let metric_nid = self.metric_name_id;
        self.keys.for_each_pair(id, |nid, vid| {
            if drop_name && Some(nid) == metric_nid {
                return;
            }
            if exclude.contains(&nid) {
                return;
            }
            out.push((nid, vid));
        });
    }

    /// Compare two `NameId`s by canonical label-name bytewise order.
    #[inline]
    pub fn name_cmp(&self, a: NameId, b: NameId) -> Ordering {
        if a == b {
            Ordering::Equal
        } else {
            self.names.get_bytes(a).cmp(self.names.get_bytes(b))
        }
    }

    /// Encode canonical-name-ordered `(NameId, ValueId)` pairs into Prometheus canonical key bytes
    /// (clears `out` first).
    #[inline]
    pub fn encode_pairs_into(&self, pairs: &[(NameId, ValueId)], out: &mut Vec<u8>) {
        out.clear();
        for &(nid, vid) in pairs {
            let k = self.names.get_bytes(nid);
            let v = self.values.get_bytes(vid);
            out.extend_from_slice(&(k.len() as u16).to_le_bytes());
            out.extend_from_slice(&(v.len() as u16).to_le_bytes());
            out.extend_from_slice(k);
            out.extend_from_slice(v);
        }
    }

    /// Encode arbitrary-order `(NameId, ValueId)` pairs into canonical key bytes, sorting by
    /// canonical label-name order only if not already sorted.
    #[inline]
    pub fn encode_pairs_sorted_into(&self, pairs: &[(NameId, ValueId)], out: &mut Vec<u8>) {
        if pairs
            .windows(2)
            .all(|w| self.names.get_bytes(w[0].0) < self.names.get_bytes(w[1].0))
        {
            self.encode_pairs_into(pairs, out);
            return;
        }
        let mut sorted: SmallVec<[(NameId, ValueId); 16]> = SmallVec::from_slice(pairs);
        sorted.sort_unstable_by(|a, b| self.names.get_bytes(a.0).cmp(self.names.get_bytes(b.0)));
        self.encode_pairs_into(&sorted, out);
    }

    /// Per-label-name presence `RoaringBitmap` (all `SeriesId`s carrying label `name`).
    #[inline]
    pub fn label_name_postings(&self, name: &str) -> Option<&RoaringBitmap> {
        let nid = self.names.get(name)?;
        let li = self.postings.get(nid as usize)?;
        (!li.is_empty()).then(|| li.name_postings())
    }

    /// Per-label-name presence `RoaringBitmap` by `NameId`.
    #[inline]
    pub fn label_name_postings_by_id(&self, name: NameId) -> Option<&RoaringBitmap> {
        let li = self.postings.get(name as usize)?;
        (!li.is_empty()).then(|| li.name_postings())
    }

    /// O(1) Roaring container disjointness check testing whether any series `< visible`
    /// carrying label `name` is also present in `bitmap`.
    #[inline]
    pub fn label_name_intersects_bitmap(
        &self,
        name: &str,
        bitmap: &RoaringBitmap,
        visible: usize,
    ) -> bool {
        let Some(p) = self.label_name_postings(name) else {
            return false;
        };
        if bitmap.is_empty() || visible == 0 {
            return false;
        }
        let max_id = (visible - 1).min(u32::MAX as usize) as u32;
        if p.max().is_none_or(|m| m <= max_id) || bitmap.max().is_none_or(|m| m <= max_id) {
            !p.is_disjoint(bitmap)
        } else {
            p.iter()
                .take_while(|&id| id <= max_id)
                .any(|id| bitmap.contains(id))
        }
    }

    /// True if sorted iteration over `name`'s values will not trigger a blocking re-sort.
    #[inline]
    pub fn is_label_sorted_ready(&self, name: &str) -> bool {
        self.names
            .get(name)
            .and_then(|nid| self.postings.get(nid as usize))
            .is_none_or(LabelIndex::is_sorted_ready)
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
        let metric_nid = self.metric_name_id;
        let type_nid = self.type_name_id;
        let unit_nid = self.unit_name_id;
        let mut meta_err = false;
        self.keys.for_each_pair(id, |nid, vid| {
            if meta_err {
                return;
            }
            if Some(nid) == type_nid || Some(nid) == unit_nid {
                meta_err = true;
                return;
            }
            let k = self.names.get_bytes(nid);
            let v = self.values.get_bytes(vid);
            orig_len += 4 + k.len() + v.len();
            let is_name = Some(nid) == metric_nid;
            let dropped = is_name && drop_name;
            let keep = if plain {
                true
            } else {
                let member = grouping.is_some_and(|g| g.iter().any(|s| s.as_bytes() == k));
                if without { !is_name && !member } else { member }
            };
            if keep && !dropped {
                out.extend_from_slice(&(k.len() as u16).to_le_bytes());
                out.extend_from_slice(&(v.len() as u16).to_le_bytes());
                out.extend_from_slice(k);
                out.extend_from_slice(v);
            }
        });
        ensure!(!meta_err, "metadata labels");
        Ok(orig_len)
    }

    fn register_new_name(
        nid: NameId,
        names: &StringPool,
        name_order: &mut Vec<NameId>,
        postings: &mut Vec<LabelIndex>,
        metric_name_id: &mut Option<NameId>,
        type_name_id: &mut Option<NameId>,
        unit_name_id: &mut Option<NameId>,
    ) {
        let name_bytes = names.get_bytes(nid);
        if name_bytes == model::NAME.as_bytes() {
            *metric_name_id = Some(nid);
        } else if name_bytes == b"__type__" {
            *type_name_id = Some(nid);
        } else if name_bytes == b"__unit__" {
            *unit_name_id = Some(nid);
        }
        let pos = name_order.partition_point(|&existing| names.get_bytes(existing) < name_bytes);
        name_order.insert(pos, nid);
        if postings.len() <= nid as usize {
            postings.resize_with(nid as usize + 1, LabelIndex::default);
        }
    }

    pub fn insert(&mut self, hash: u64, key: &[u8]) -> Result<SeriesId> {
        ensure!(self.len() < model::MAX_SERIES, "series id limit reached");
        let id = self.len() as SeriesId;
        let mut pairs: SmallVec<[(NameId, ValueId, bool); 16]> = SmallVec::new();
        {
            let name_order = &mut self.name_order;
            let postings = &mut self.postings;
            let metric_nid = &mut self.metric_name_id;
            let type_nid = &mut self.type_name_id;
            let unit_nid = &mut self.unit_name_id;
            self.keys.push(
                key,
                &mut self.names,
                &mut self.values,
                Some(&mut pairs),
                |nid, names| {
                    Self::register_new_name(
                        nid, names, name_order, postings, metric_nid, type_nid, unit_nid,
                    );
                },
            )?;
        }
        self.key_crc.update(&(key.len() as u16).to_le_bytes());
        self.key_crc.update(key);
        let keys = &self.keys;
        let names = &self.names;
        let values = &self.values;
        self.ids[id_shard_index(hash)]
            .insert_unique(hash, id, |id| keys.fingerprint(*id, names, values));
        for (nid, vid, val_is_new) in pairs {
            self.postings[nid as usize].push(id, vid, val_is_new);
        }
        Ok(id)
    }

    pub fn register(&mut self, hash: u64, key: &[u8]) -> Result<SeriesId> {
        ensure!(self.len() < model::MAX_SERIES, "series id limit reached");
        let id = self.len() as SeriesId;
        {
            let name_order = &mut self.name_order;
            let postings = &mut self.postings;
            let metric_nid = &mut self.metric_name_id;
            let type_nid = &mut self.type_name_id;
            let unit_nid = &mut self.unit_name_id;
            self.keys.push(
                key,
                &mut self.names,
                &mut self.values,
                None,
                |nid, names| {
                    Self::register_new_name(
                        nid, names, name_order, postings, metric_nid, type_nid, unit_nid,
                    );
                },
            )?;
        }
        self.key_crc.update(&(key.len() as u16).to_le_bytes());
        self.key_crc.update(key);
        let keys = &self.keys;
        let names = &self.names;
        let values = &self.values;
        self.ids[id_shard_index(hash)]
            .insert_unique(hash, id, |id| keys.fingerprint(*id, names, values));
        Ok(id)
    }

    /// Append a validated recovered key into the arena without probing `ids` yet.
    /// Caller must update `key_crc` and finalize with `populate_recovered_ids_with_index`.
    pub fn append_recovered_key(&mut self, key: &[u8]) -> Result<SeriesId> {
        ensure!(self.len() < model::MAX_SERIES, "series id limit reached");
        let id = self.len() as SeriesId;
        let name_order = &mut self.name_order;
        let postings = &mut self.postings;
        let metric_nid = &mut self.metric_name_id;
        let type_nid = &mut self.type_name_id;
        let unit_nid = &mut self.unit_name_id;
        self.keys.push(
            key,
            &mut self.names,
            &mut self.values,
            None,
            |nid, names| {
                Self::register_new_name(
                    nid, names, name_order, postings, metric_nid, type_nid, unit_nid,
                );
            },
        )?;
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
    /// on the same immutable `Keys` + `StringPool` arenas.
    pub fn populate_recovered_ids_with_index(
        &mut self,
        shard_entries: Vec<Vec<(u64, SeriesId)>>,
        saved: Option<(IndexImage, u32)>,
    ) -> Result<()> {
        ensure!(shard_entries.len() == ID_SHARDS, "invalid shard count");
        let keys = &self.keys;
        let names = &self.names;
        let values = &self.values;
        let ids = &mut self.ids;
        let (ids_res, index_res) = rayon::join(
            || {
                ids.par_iter_mut()
                    .zip(shard_entries.into_par_iter())
                    .try_for_each(|(table, entries)| -> Result<()> {
                        if entries.len() > table.capacity() {
                            table.reserve(entries.len() - table.len(), |&existing| {
                                keys.fingerprint(existing, names, values)
                            });
                        }
                        for (hash, id) in entries {
                            ensure!((id as usize) < keys.len(), "series id out of bounds");
                            match table.entry(
                                hash,
                                |&existing| keys.equals_id(existing, id),
                                |&existing| keys.fingerprint(existing, names, values),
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
                    (
                        through,
                        image.decode_prefix(keys, names, values, prefix_crc),
                    )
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

    /// Insert trailing recovered series IDs (appended after a snapshot prefix) into the 64
    /// hash shards in parallel with duplicate detection.
    pub fn populate_recovered_ids_tail(
        &mut self,
        shard_entries: Vec<Vec<(u64, SeriesId)>>,
    ) -> Result<()> {
        ensure!(shard_entries.len() == ID_SHARDS, "invalid shard count");
        let keys = &self.keys;
        let names = &self.names;
        let values = &self.values;
        self.ids
            .par_iter_mut()
            .zip(shard_entries.into_par_iter())
            .try_for_each(|(table, entries)| -> Result<()> {
                if entries.is_empty() {
                    return Ok(());
                }
                let needed = table.len() + entries.len();
                if needed > table.capacity() {
                    table.reserve(entries.len(), |&existing| {
                        keys.fingerprint(existing, names, values)
                    });
                }
                for (hash, id) in entries {
                    ensure!((id as usize) < keys.len(), "series id out of bounds");
                    match table.entry(
                        hash,
                        |&existing| keys.equals_id(existing, id),
                        |&existing| keys.fingerprint(existing, names, values),
                    ) {
                        Entry::Occupied(_) => anyhow::bail!("duplicate series definition"),
                        Entry::Vacant(slot) => {
                            slot.insert(id);
                        }
                    }
                }
                Ok(())
            })
    }

    pub fn key_crc_digest(&self) -> u32 {
        self.key_crc.clone().finalize()
    }

    pub(super) fn index_existing_key(&mut self, id: SeriesId) {
        let keys = &self.keys;
        let postings = &mut self.postings;
        keys.for_each_pair(id, |nid, vid| {
            postings[nid as usize].push(id, vid, false);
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

    fn plan_matchers<'a>(
        &'a self,
        filters: &[Matcher],
        visible: usize,
        regex_matches: &mut impl FnMut(usize, &str) -> bool,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<MatchPlan<'a>> {
        let mut include: Vec<Cow<'a, Postings>> = Vec::new();
        let mut exclude: Vec<Cow<'a, Postings>> = Vec::new();
        let mut bound = visible;
        let mut residual: Vec<ResidualMatcher<'a>> = Vec::new();
        check()?;

        // Pass 1: Non-empty exact `=` / `!=` via O(1) dictionary + integer ValueId lookup.
        for m in filters.iter().filter(|m| m.op <= 1 && !m.value.is_empty()) {
            let p = self
                .names
                .get(m.name.as_str())
                .zip(self.values.get(m.value.as_str()))
                .and_then(|(nid, vid)| self.postings[nid as usize].get_by_val(vid, &self.values));
            match (p, m.op) {
                (None, 0) => return Ok(MatchPlan::Empty),
                (Some(set), 0) => {
                    bound = bound.min(set.len());
                    include.push(set);
                }
                (Some(set), _) => exclude.push(set),
                _ => {}
            }
        }

        // Pass 2: Empty exact `=""` / `!=""` in O(1) using per-label presence RoaringBitmap.
        for m in filters.iter().filter(|m| m.op <= 1 && m.value.is_empty()) {
            let li = self
                .names
                .get(m.name.as_str())
                .map(|nid| &self.postings[nid as usize])
                .filter(|li| !li.is_empty());
            match (li, m.op) {
                (None, 1) => return Ok(MatchPlan::Empty),
                (None, _) => {}
                (Some(li), 1) => {
                    bound = bound.min(li.name_postings().len() as usize);
                    include.push(Cow::Borrowed(li.name_postings_ref()));
                }
                (Some(li), _) => {
                    exclude.push(Cow::Borrowed(li.name_postings_ref()));
                }
            }
        }

        // Pass 3: Regex `=~` / `!~` using structured MatcherPlan (Exact, ExactSet, Sorted Prefix,
        // adaptive Trigram Substring / HIR RequiredLiterals) + lazy C \ E negative pushdown.
        for (i, m) in filters.iter().enumerate() {
            if m.op <= 1 {
                continue;
            }
            check()?;
            let default = regex_matches(i, "");
            let Some(nid) = self.names.get(m.name.as_str()) else {
                if !default {
                    return Ok(MatchPlan::Empty);
                }
                continue;
            };
            let li = &self.postings[nid as usize];
            if li.is_empty() {
                if !default {
                    return Ok(MatchPlan::Empty);
                }
                continue;
            }

            let plan = analyze_regex_plan(&m.value);
            let inner_matches_empty = if m.op == 2 { default } else { !default };

            // Handle MatchAll immediately.
            if matches!(plan, MatcherPlan::MatchAll) {
                if m.op == 2 && default {
                    continue;
                }
                if m.op == 3 && !default {
                    return Ok(MatchPlan::Empty);
                }
            }

            // Handle exact empty pattern `=~ ""` / `!~ ""` via O(1) presence bitmap.
            if matches!(&plan, MatcherPlan::Exact(s) if s.is_empty()) {
                if m.op == 2 && default {
                    exclude.push(Cow::Borrowed(li.name_postings_ref()));
                    continue;
                }
                if m.op == 3 && !default {
                    bound = bound.min(li.name_postings().len() as usize);
                    include.push(Cow::Borrowed(li.name_postings_ref()));
                    continue;
                }
            }

            // Handle `!~ "|a|b"` (empty + finite non-empty set under `!~`):
            // equivalent to `has_label AND value NOT IN {a, b}` in O(|set|).
            if m.op == 3
                && inner_matches_empty
                && let MatcherPlan::ExactSet(lits) = &plan
                && lits.len() * 4 < li.len()
                && li.len() > 16
            {
                bound = bound.min(li.name_postings().len() as usize);
                include.push(Cow::Borrowed(li.name_postings_ref()));
                for lit in lits {
                    if lit.is_empty() {
                        continue;
                    }
                    if let Some(vid) = self.values.get(lit.as_str())
                        && let Some(p) = li.get_by_val(vid, &self.values)
                        && !regex_matches(i, self.values.get_str(vid))
                    {
                        exclude.push(p);
                    }
                }
                continue;
            }

            let mut sets: Vec<Cow<'a, Postings>> = Vec::new();
            let mut count = 0usize;
            let mut handled = false;

            if !inner_matches_empty {
                match &plan {
                    MatcherPlan::Exact(lit) => {
                        if let Some(vid) = self.values.get(lit.as_str())
                            && let Some(p) = li.get_by_val(vid, &self.values)
                            && regex_matches(i, self.values.get_str(vid)) != default
                        {
                            count += p.len();
                            sets.push(p);
                        }
                        handled = true;
                    }
                    MatcherPlan::ExactSet(lits) if lits.len() * 4 < li.len() && li.len() > 16 => {
                        for lit in lits {
                            if let Some(vid) = self.values.get(lit.as_str())
                                && let Some(p) = li.get_by_val(vid, &self.values)
                                && regex_matches(i, self.values.get_str(vid)) != default
                            {
                                count += p.len();
                                sets.push(p);
                            }
                        }
                        handled = true;
                    }
                    MatcherPlan::Prefix(prefix) if li.len() > 64 && bound > 64 => {
                        let mut slots = Vec::new();
                        li.prefix_slots(&self.values, prefix.as_bytes(), &mut slots);
                        for (j, slot) in slots.into_iter().enumerate() {
                            if j.is_multiple_of(512) {
                                check()?;
                            }
                            let vid = li.slot_val_id(slot);
                            if regex_matches(i, self.values.get_str(vid)) != default {
                                let (_, p) = li.slot_val_and_postings(slot);
                                count += p.len();
                                sets.push(p);
                            }
                        }
                        handled = true;
                    }
                    MatcherPlan::Substring(lit)
                        if lit.len() >= 3 && li.len() > TRIGRAM_THRESHOLD && bound > 64 =>
                    {
                        if let Some(cands) = li.trigram_literal(&self.values, lit.as_bytes()) {
                            let finder = memchr::memmem::Finder::new(lit.as_bytes());
                            for (j, slot) in cands.iter().enumerate() {
                                if j.is_multiple_of(512) {
                                    check()?;
                                }
                                let vid = li.slot_val_id(slot);
                                let val_bytes = self.values.get_bytes(vid);
                                if finder.find(val_bytes).is_some()
                                    && regex_matches(i, self.values.get_str(vid)) != default
                                {
                                    let (_, p) = li.slot_val_and_postings(slot);
                                    count += p.len();
                                    sets.push(p);
                                }
                            }
                            handled = true;
                        }
                    }
                    MatcherPlan::Filtered {
                        prefix,
                        suffix,
                        required,
                        any_of,
                    } if li.len() > 64 && bound > 64 => {
                        let mut narrowed: Option<Vec<u32>> = None;
                        if let Some(p) = prefix {
                            let mut slots = Vec::new();
                            li.prefix_slots(&self.values, p.as_bytes(), &mut slots);
                            if slots.len() > 4_096
                                && let Some(tri) = li.trigram_required(&self.values, required)
                            {
                                slots.retain(|s| tri.contains(*s));
                            }
                            narrowed = Some(slots);
                        } else if let Some(tri) = li.trigram_required(&self.values, required) {
                            let mut slots = Vec::with_capacity(tri.len() as usize);
                            if let Some(any_tri) = li.trigram_any_of(&self.values, any_of) {
                                slots.extend((tri & any_tri).iter());
                            } else {
                                slots.extend(tri.iter());
                            }
                            narrowed = Some(slots);
                        } else if let Some(any_tri) = li.trigram_any_of(&self.values, any_of) {
                            let mut slots = Vec::with_capacity(any_tri.len() as usize);
                            slots.extend(any_tri.iter());
                            narrowed = Some(slots);
                        }

                        if let Some(slots) = narrowed {
                            let p_bytes = prefix.as_deref().map(str::as_bytes);
                            let s_bytes = suffix.as_deref().map(str::as_bytes);
                            for (j, slot) in slots.into_iter().enumerate() {
                                if j.is_multiple_of(512) {
                                    check()?;
                                }
                                let vid = li.slot_val_id(slot);
                                let vb = self.values.get_bytes(vid);
                                if p_bytes.is_some_and(|p| !vb.starts_with(p)) {
                                    continue;
                                }
                                if s_bytes.is_some_and(|s| !vb.ends_with(s)) {
                                    continue;
                                }
                                if required.iter().any(|r| !contains_bytes(vb, r.as_bytes())) {
                                    continue;
                                }
                                if regex_matches(i, self.values.get_str(vid)) != default {
                                    let (_, p) = li.slot_val_and_postings(slot);
                                    count += p.len();
                                    sets.push(p);
                                }
                            }
                            handled = true;
                        }
                    }
                    _ => {}
                }
            }

            if !handled {
                if li.len() > (bound / 4).clamp(1, 65_536) {
                    residual.push(ResidualMatcher::new(
                        i,
                        m.op,
                        Some(nid),
                        default,
                        bound,
                        li.len(),
                        self.values.len(),
                    ));
                    continue;
                }
                let sub_finder = match &plan {
                    MatcherPlan::Substring(lit) if !inner_matches_empty => {
                        Some(memchr::memmem::Finder::new(lit.as_bytes()))
                    }
                    _ => None,
                };
                let mut j = 0usize;
                li.for_each_value(&self.values, |val_str, p| {
                    if j.is_multiple_of(512) {
                        check()?;
                    }
                    j += 1;
                    let fast_skip = if let Some(ref finder) = sub_finder {
                        finder.find(val_str.as_bytes()).is_none()
                    } else {
                        false
                    };
                    if !fast_skip && regex_matches(i, val_str) != default {
                        count += p.len();
                        sets.push(p);
                    }
                    Ok(())
                })?;
            }

            if count == 0 {
                if !default {
                    return Ok(MatchPlan::Empty);
                }
            } else if sets.len() > 1 && count > bound.saturating_mul(4) {
                residual.push(ResidualMatcher::new(
                    i,
                    m.op,
                    Some(nid),
                    default,
                    bound,
                    li.len(),
                    self.values.len(),
                ));
            } else if default {
                exclude.push(Postings::union(sets));
            } else {
                bound = bound.min(count);
                include.push(Postings::union(sets));
            }
        }

        include.sort_unstable_by_key(|set| set.len());
        Ok(MatchPlan::Eval {
            include,
            exclude,
            residual,
            bound,
        })
    }

    /// Evaluate selector matchers returning a compact [`Cow<'_, Postings>`] without
    /// flattening large `RoaringBitmap` postings to `Vec<SeriesId>` when avoidable.
    /// Ideal for metadata endpoints (`/labels`, `/label/:name/values`, `/series`).
    pub fn try_matching_postings<'a>(
        &'a self,
        filters: &[Matcher],
        visible: usize,
        mut regex_matches: impl FnMut(usize, &str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Cow<'a, Postings>> {
        let visible = visible.min(self.len());
        if visible == 0 {
            return Ok(Cow::Owned(Postings::Small(Vec::new())));
        }
        let MatchPlan::Eval {
            mut include,
            exclude,
            residual,
            bound,
        } = self.plan_matchers(filters, visible, &mut regex_matches, &mut check)?
        else {
            return Ok(Cow::Owned(Postings::Small(Vec::new())));
        };

        // Zero-copy fast path: single include posting with no excludes/residuals and all IDs visible.
        if residual.is_empty()
            && exclude.is_empty()
            && include.len() == 1
            && include[0].max_id().is_none_or(|m| (m as usize) < visible)
        {
            return Ok(include.pop().unwrap());
        }

        // Pure RoaringBitmap intersection/subtraction when residual is empty and at least one
        // Large include is present (avoids materializing a giant `Vec<u32>`).
        if residual.is_empty()
            && !include.is_empty()
            && include
                .iter()
                .all(|p| matches!(p.as_ref(), Postings::Large(_)))
            && (include.len() > 1 || !exclude.is_empty())
        {
            let first = include.remove(0);
            let mut bits = first.to_bitmap(visible);
            for p in &include {
                check()?;
                match p.as_ref() {
                    Postings::Large(b) => bits &= b.as_ref(),
                    _ => unreachable!(),
                }
                if bits.is_empty() {
                    return Ok(Cow::Owned(Postings::Small(Vec::new())));
                }
            }
            for p in &exclude {
                check()?;
                match p.as_ref() {
                    Postings::Large(b) => bits -= b.as_ref(),
                    Postings::One(id) => {
                        bits.remove(*id);
                    }
                    Postings::Small(ids) => {
                        for &id in ids {
                            bits.remove(id);
                        }
                    }
                }
                if bits.is_empty() {
                    return Ok(Cow::Owned(Postings::Small(Vec::new())));
                }
            }
            return Ok(Cow::Owned(Postings::Large(Box::new(bits))));
        }

        // General path: finish evaluation and wrap sorted IDs.
        let ids = self.finish_matching(
            include,
            exclude,
            residual,
            bound,
            visible,
            usize::MAX,
            &mut regex_matches,
            &mut check,
        )?;
        Ok(Cow::Owned(Postings::from_sorted_ids(ids)))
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
        let MatchPlan::Eval {
            include,
            exclude,
            residual,
            bound,
        } = self.plan_matchers(filters, visible, &mut regex_matches, &mut check)?
        else {
            return Ok(Vec::new());
        };
        self.finish_matching(
            include,
            exclude,
            residual,
            bound,
            visible,
            limit,
            &mut regex_matches,
            &mut check,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_matching<'a>(
        &'a self,
        mut include: Vec<Cow<'a, Postings>>,
        mut exclude: Vec<Cow<'a, Postings>>,
        mut residual: Vec<ResidualMatcher<'a>>,
        mut bound: usize,
        visible: usize,
        limit: usize,
        regex_matches: &mut impl FnMut(usize, &str) -> bool,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Vec<SeriesId>> {
        // Wide predicates can intersect compressed containers once instead
        // of probing every other posting for each candidate. Keep narrow
        // lookups and low selection limits lazy.
        if bound.min(limit) >= 2048
            && include
                .iter()
                .all(|p| matches!(p.as_ref(), Postings::Large(_)))
            && let Some((first, others)) = include.split_first_mut()
            && (!others.is_empty()
                || exclude
                    .iter()
                    .any(|p| matches!(p.as_ref(), Postings::Large(_))))
        {
            if let Postings::Large(bits) = first.to_mut() {
                for p in others {
                    check()?;
                    if let Postings::Large(set) = p.as_ref() {
                        *bits.as_mut() &= set.as_ref();
                    }
                }
                for p in &exclude {
                    if let Postings::Large(set) = p.as_ref() {
                        check()?;
                        *bits.as_mut() -= set.as_ref();
                    }
                }
                bound = bound.min(bits.len() as usize);
            }
            include.truncate(1);
            exclude.retain(|p| !matches!(p.as_ref(), Postings::Large(_)));
        }

        // Fast direct-collect path when only one posting remains and there are no excludes/residuals.
        if include.len() == 1 && exclude.is_empty() && residual.is_empty() {
            let p = include[0].as_ref();
            if p.max_id().is_none_or(|m| (m as usize) < visible) {
                let len = p.len();
                ensure!(len <= limit, crate::model::SelectionLimit::Series(limit));
                let mut ids = Vec::with_capacity(len);
                match p {
                    Postings::One(id) => ids.push(*id),
                    Postings::Small(v) => ids.extend_from_slice(v),
                    Postings::Large(b) => ids.extend(b.iter()),
                }
                return Ok(ids);
            }
        }

        let (mut buf_a, mut buf_b);
        let mut used = 1;
        let candidates: Box<dyn Iterator<Item = SeriesId> + '_> = if bound.min(limit) >= 16
            && let Some(first) = include.first()
            && let Postings::Small(a) = first.as_ref()
            && a.len() <= SMALL_IDS
        {
            buf_a = [0; SMALL_IDS];
            buf_b = [0; SMALL_IDS];
            let mut cur_len = a.len();
            let mut use_a = false;
            let mut has_buf = false;
            if let Some(second) = include.get(1)
                && let Postings::Small(b) = second.as_ref()
                && b.len() <= SMALL_IDS
            {
                cur_len = crate::kernel::postings::intersect(a, b, &mut buf_a);
                bound = bound.min(cur_len);
                used = 2;
                use_a = true;
                has_buf = true;
            }
            if cur_len >= 16
                && exclude
                    .iter()
                    .any(|p| matches!(p.as_ref(), Postings::Small(ex) if ex.len() >= 16))
            {
                for p in &exclude {
                    if let Postings::Small(ex) = p.as_ref() {
                        if cur_len == 0 {
                            break;
                        }
                        if !has_buf {
                            cur_len = crate::kernel::postings::diff(a, ex, &mut buf_a);
                            use_a = true;
                            has_buf = true;
                        } else if use_a {
                            cur_len =
                                crate::kernel::postings::diff(&buf_a[..cur_len], ex, &mut buf_b);
                            use_a = false;
                        } else {
                            cur_len =
                                crate::kernel::postings::diff(&buf_b[..cur_len], ex, &mut buf_a);
                            use_a = true;
                        }
                    }
                }
                exclude.retain(|p| !matches!(p.as_ref(), Postings::Small(_)));
                bound = bound.min(cur_len);
            }
            if has_buf {
                if use_a {
                    Box::new(buf_a[..cur_len].iter().copied())
                } else {
                    Box::new(buf_b[..cur_len].iter().copied())
                }
            } else {
                first.iter()
            }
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
            if residual
                .iter_mut()
                .all(|rm| rm.eval(self, id, regex_matches))
            {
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
            .name_order
            .iter()
            .filter_map(|&nid| {
                let len = self.postings[nid as usize].len();
                (len > 0).then(|| (self.names.get_str(nid), len))
            })
            .collect();
        counts.sort_unstable_by_key(|x| std::cmp::Reverse(x.1));
        counts
    }

    pub fn label_names(&self) -> impl Iterator<Item = &str> {
        self.name_order
            .iter()
            .filter(|&&nid| !self.postings[nid as usize].is_empty())
            .map(|&nid| self.names.get_str(nid))
    }

    pub fn label_name_count(&self) -> usize {
        self.postings.iter().filter(|li| !li.is_empty()).count()
    }

    pub fn label_value_count(&self, name: &str) -> usize {
        self.names
            .get(name)
            .map_or(0, |nid| self.postings[nid as usize].len())
    }

    pub fn for_each_label_value(
        &self,
        name: &str,
        f: impl FnMut(&str, Cow<'_, Postings>) -> Result<()>,
    ) -> Result<()> {
        if let Some(nid) = self.names.get(name) {
            self.postings[nid as usize].for_each_value(&self.values, f)?;
        }
        Ok(())
    }

    pub fn try_for_each_label_value<'a, B>(
        &'a self,
        name: &str,
        f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        if let Some(nid) = self.names.get(name) {
            return self.postings[nid as usize].try_for_each_raw(&self.values, f);
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Stream `(value_str, first_id, many_postings)` in strictly ascending lexicographical order
    /// with instant `ControlFlow::Break` early termination (`O(K)` for `limit=K`).
    pub fn try_for_each_label_value_sorted<'a, B>(
        &'a self,
        name: &str,
        f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        if let Some(nid) = self.names.get(name) {
            return self.postings[nid as usize].try_for_each_sorted(&self.values, f);
        }
        Ok(ControlFlow::Continue(()))
    }

    /// Short-circuiting label posting scan that skips UTF-8 decoding of value bytes.
    pub fn try_for_each_label_posting<B>(
        &self,
        name: &str,
        f: impl FnMut(SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        if let Some(nid) = self.names.get(name) {
            return self.postings[nid as usize].try_for_each_postings_raw(f);
        }
        Ok(ControlFlow::Continue(()))
    }

    pub fn label_postings(&self, name: &str, value: &str) -> Option<Cow<'_, Postings>> {
        let nid = self.names.get(name)?;
        let vid = self.values.get(value)?;
        self.postings[nid as usize].get_by_val(vid, &self.values)
    }

    pub fn metric_names(&self) -> impl Iterator<Item = &str> {
        let list = self
            .metric_name_id
            .map(|nid| self.postings[nid as usize].collect_value_strs(&self.values))
            .unwrap_or_default();
        list.into_iter()
    }

    pub fn has_metric_before(&self, name: &str, visible: usize) -> bool {
        let Some(nid) = self.metric_name_id else {
            return false;
        };
        let Some(vid) = self.values.get(name) else {
            return false;
        };
        self.postings[nid as usize]
            .get_by_val(vid, &self.values)
            .and_then(|set| set.iter().next())
            .is_some_and(|id| (id as usize) < visible)
    }

    pub fn label_pairs(&self) -> usize {
        self.postings.iter().map(LabelIndex::len).sum()
    }

    pub fn top_metrics(&self, n: usize) -> Vec<(&str, usize)> {
        let mut metrics = self
            .metric_name_id
            .map(|nid| self.postings[nid as usize].collect_value_counts(&self.values))
            .unwrap_or_default();
        metrics.sort_unstable_by_key(|x| std::cmp::Reverse(x.1));
        metrics.truncate(n);
        metrics
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::fingerprint;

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
        #[cfg(feature = "profile-kernels")]
        {
            let before = crate::kernel::profile::calls()
                .find(|(n, _)| *n == "KEYDIFF")
                .map(|(_, v)| v)
                .unwrap_or(0);
            assert!(c.key_equals(0, &keys[0]));
            let after = crate::kernel::profile::calls()
                .find(|(n, _)| *n == "KEYDIFF")
                .map(|(_, v)| v)
                .unwrap_or(0);
            assert!(
                after > before,
                "long label entry must exercise keydiff leaf"
            );
        }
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

    #[test]
    fn small_postings_union_and_diff_match_full_scan() {
        let mut c = Catalog::default();
        for i in 0..400u32 {
            let mut k = Vec::new();
            let host = format!("h{}", i % 10);
            let group = format!("g{}", i % 4);
            let role = format!("r{}", i % 8);
            model::encode_key(
                &mut [
                    (model::NAME, "req"),
                    ("host", &host),
                    ("group", &group),
                    ("role", &role),
                    ("id", &i.to_string()),
                ],
                &mut k,
            )
            .unwrap();
            c.insert(fingerprint(&k), &k).unwrap();
        }
        // Small union (<= 128), large union (> 128 from Small sets), and Small diff (!= / !~)
        for case in [
            vec![("host", 2, "h0|h1|h2"), ("role", 1, "r0")],
            vec![("host", 2, "h0|h1"), ("role", 3, "r1|r2")],
            vec![("group", 0, "g1"), ("host", 3, "h1|h5|h9")],
            vec![("host", 2, "h0|h1|h2|h3|h4"), ("role", 1, "r3")],
        ] {
            let filters: Vec<_> = case
                .into_iter()
                .map(|(n, op, v)| {
                    Matcher {
                        name: n.into(),
                        op,
                        value: v.into(),
                    }
                    .compile()
                    .unwrap()
                })
                .collect();
            for visible in [1, 32, 128, 400] {
                let expected: Vec<SeriesId> = (0..visible as SeriesId)
                    .filter(|&id| {
                        filters
                            .iter()
                            .all(|f| f.matches(c.label(id, &f.matcher.name)))
                    })
                    .collect();
                assert_eq!(c.matching(&filters, visible), expected);
            }
        }
    }

    #[test]
    fn high_card_trigram_sorted_presence_sharded_reload_and_value_id_api() -> Result<()> {
        // 105,000 series (> TRIGRAM_THRESHOLD=4096 and > SHARD_VALUES=16384 and > 8192 residual cache).
        let n = 105_000usize;
        let mut c = Catalog::with_capacity(n);
        let mut raw_keys = Vec::with_capacity(n);
        for i in 0..n {
            let mut k = Vec::new();
            let metric = if i < 60_000 {
                "metric_alpha"
            } else {
                "metric_beta"
            };
            let tag_a = if i % 7_777 == 0 {
                format!("alpha-deadbeef-{i:06}")
            } else if i % 3_333 == 0 {
                format!("beta-cafebabe-{i:06}")
            } else {
                format!("item-{i:06x}-v{}", i % 17)
            };
            let tag_b = format!("grp-{:05}", i % 25_000);
            let region = ["east", "west", "south", "north"][i % 4];
            let mut labels = vec![
                (model::NAME, metric),
                ("region", region),
                ("tag_a", &tag_a as &str),
                ("tag_b", &tag_b as &str),
            ];
            if i >= 60_000 {
                labels.push(("ephemeral_only", &tag_a));
            }
            model::encode_key(&mut labels, &mut k)?;
            c.insert(fingerprint(&k), &k)?;
            if i < 5 {
                raw_keys.push(k);
            }
        }

        // 1. Verify NameId / ValueId read-only projection API & zero-copy round-trip.
        let nid_name = c.metric_name_id().expect("__name__");
        assert_eq!(c.name_id(model::NAME), Some(nid_name));
        assert_eq!(c.name_str(nid_name), model::NAME);
        let nid_reg = c.name_id("region").unwrap();
        let nid_a = c.name_id("tag_a").unwrap();
        let nid_eph = c.name_id("ephemeral_only").unwrap();
        let mut out_vids = [None; 3];
        c.series_label_value_ids(0, &[nid_name, nid_reg, nid_eph], &mut out_vids);
        assert_eq!(c.value_str(out_vids[0].unwrap()), "metric_alpha");
        assert_eq!(c.value_str(out_vids[1].unwrap()), "east");
        assert_eq!(out_vids[2], None);
        assert_eq!(
            c.value_id("metric_alpha"),
            out_vids[0],
            "global ValueId must match"
        );
        assert!(c.value_count() >= n);
        let mut pairs = Vec::new();
        c.series_pairs_into(0, &mut pairs);
        let mut reencoded = Vec::new();
        c.encode_pairs_into(&pairs, &mut reencoded);
        assert_eq!(reencoded, raw_keys[0]);
        // Reversed pairs sorted back into exact canonical key bytes.
        let mut reversed = pairs.clone();
        reversed.reverse();
        c.encode_pairs_sorted_into(&reversed, &mut reencoded);
        assert_eq!(reencoded, raw_keys[0]);
        let mut without = Vec::new();
        c.series_pairs_without(0, &[nid_reg], true, &mut without);
        assert!(
            without
                .iter()
                .all(|&(nid, _)| nid != nid_name && nid != nid_reg)
        );
        assert_eq!(c.name_cmp(nid_name, nid_reg), Ordering::Less);
        assert_eq!(
            c.series_label_value_id(60_000, nid_a),
            c.series_label_value_id(60_000, nid_eph),
            "identical strings across different labels share one global ValueId"
        );

        // 2. Verify Per-Label-Name presence RoaringBitmap (O(1) disjointness).
        let alpha_bmp = match c
            .label_postings(model::NAME, "metric_alpha")
            .unwrap()
            .as_ref()
        {
            Postings::Large(b) => b.as_ref().clone(),
            _ => panic!("expected large posting"),
        };
        assert!(!c.label_name_intersects_bitmap("ephemeral_only", &alpha_bmp, n));
        assert!(c.label_name_intersects_bitmap("tag_a", &alpha_bmp, n));
        assert_eq!(
            c.label_name_postings("ephemeral_only").unwrap().len(),
            45_000
        );
        assert_eq!(c.label_name_postings_by_id(nid_eph).unwrap().len(), 45_000);

        // 3. Verify Trigram substring, negative regex, prefix, HIR required/any_of, and residual.
        let check_cases = [
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_a", 2, ".*deadbeef.*"),
            ],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_b", 2, ".*00042.*")],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_b", 3, ".*000.*")],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_a", 2, "alpha-.*")],
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_a", 2, ".*(deadbeef|cafebabe).*"),
            ],
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_a", 2, ".+deadbeef.+"),
            ],
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_a", 2, "alpha-deadbeef-000000|beta-cafebabe-003333"),
            ],
            vec![("ephemeral_only", 1, "")],
            vec![(model::NAME, 0, "metric_alpha"), ("ephemeral_only", 0, "")],
            // Case-insensitive regex (no case-sensitive literal -> exercises 2-bit residual cache).
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_b", 2, "(?i)grp-0001[0-5]"),
            ],
        ];
        for case in &check_cases {
            let filters: Vec<_> = case
                .iter()
                .map(|&(name, op, val)| {
                    Matcher {
                        name: name.into(),
                        op,
                        value: val.into(),
                    }
                    .compile()
                    .unwrap()
                })
                .collect();
            let got = c.matching(&filters, n);
            let expected: Vec<SeriesId> = (0..n as SeriesId)
                .filter(|&id| {
                    filters
                        .iter()
                        .all(|f| f.matches(c.label(id, &f.matcher.name)))
                })
                .collect();
            assert_eq!(got, expected, "mismatch for case {case:?}");
        }

        // 4. Verify sorted value dictionary early-stop `limit=K`.
        let mut first_100 = Vec::new();
        let mut visited = 0usize;
        let _ = c.try_for_each_label_value_sorted("tag_a", |v, _, _| {
            visited += 1;
            first_100.push(v.to_owned());
            if first_100.len() == 100 {
                return Ok(ControlFlow::Break(()));
            }
            Ok(ControlFlow::Continue(()))
        })?;
        assert_eq!(visited, 100);
        assert!(first_100.windows(2).all(|w| w[0] < w[1]));

        // 5. Incremental append AFTER trigram & sorted caches were populated.
        for i in n..n + 200 {
            let mut k = Vec::new();
            let tag_a = if i == n + 50 {
                "aaa-000-deadbeef-new".to_owned()
            } else {
                format!("zzz-new-{i}")
            };
            model::encode_key(
                &mut [
                    (model::NAME, "metric_alpha"),
                    ("region", "east"),
                    ("tag_a", &tag_a),
                    ("tag_b", "grp-00042"),
                ],
                &mut k,
            )?;
            c.insert(fingerprint(&k), &k)?;
        }
        let f_inc = [Matcher {
            name: "tag_a".into(),
            op: 2,
            value: ".*deadbeef.*".into(),
        }
        .compile()?];
        let got_inc = c.matching(&f_inc, c.len());
        assert!(got_inc.contains(&((n + 50) as u32)));
        let mut first_val = String::new();
        let _ = c.try_for_each_label_value_sorted("tag_a", |v, _, _| {
            first_val = v.to_owned();
            Ok(ControlFlow::Break(()))
        })?;
        assert_eq!(first_val, "aaa-000-deadbeef-new");

        // 6. Unbounded multi-shard ZMPS0002 persistence + mmap open + corruption rejection.
        let image = c
            .index_image()?
            .expect("must emit unbounded ZMPS0002 image");
        let tmp_dir = std::env::temp_dir();
        let idx_path = tmp_dir.join(format!("zm_p1_sharded_test_{}.idx", std::process::id()));
        std::fs::write(&idx_path, &image.bytes)?;
        let opened = IndexImage::open(&idx_path).expect("mmap open must succeed");
        assert_eq!(opened.through, c.len());

        // Restore onto a fresh catalog populated via append_recovered_key + shard entries.
        let mut restored = Catalog::with_capacity(c.len());
        let mut shard_entries: Vec<Vec<(u64, SeriesId)>> =
            (0..ID_SHARDS).map(|_| Vec::new()).collect();
        for id in 0..c.len() as SeriesId {
            let k = c.key(id);
            let h = fingerprint(&k);
            let rid = restored.append_recovered_key(&k)?;
            restored.update_key_crc_for(&k);
            shard_entries[id_shard_index(h)].push((h, rid));
        }
        let crc = restored.key_crc_digest();
        restored.populate_recovered_ids_with_index(shard_entries, Some((opened, crc)))?;
        assert_eq!(restored.indexed_on_open(), c.len());
        assert!(restored.is_label_sorted_ready("tag_a"));
        assert_eq!(restored.matching(&f_inc, restored.len()), got_inc);
        assert_eq!(
            restored
                .label_name_postings("ephemeral_only")
                .unwrap()
                .len(),
            45_000
        );

        // Verify corruption detection across header, directory, and shard payload.
        for flip_pos in [10usize, 20, 32, image.bytes.len() - 10] {
            let mut bad = image.bytes.clone();
            bad[flip_pos] ^= 0x55;
            std::fs::write(&idx_path, &bad)?;
            assert!(
                IndexImage::open(&idx_path).is_none(),
                "corrupted byte at {flip_pos} must be rejected"
            );
        }
        let _ = std::fs::remove_file(&idx_path);

        // 7. Verify Utf8Arena rejects invalid UTF-8 at public Catalog boundary (zero UB).
        let mut bad_key = Vec::new();
        bad_key.extend_from_slice(&8u16.to_le_bytes());
        bad_key.extend_from_slice(&2u16.to_le_bytes());
        bad_key.extend_from_slice(b"__name__");
        bad_key.extend_from_slice(&[0xFF, 0xFE]);
        assert!(restored.insert(fingerprint(&bad_key), &bad_key).is_err());
        Ok(())
    }

    #[test]
    fn concurrent_rayon_sorted_and_trigram_builds_never_deadlock() -> Result<()> {
        let n = 10_000usize;
        let mut c = Catalog::with_capacity(n);
        for i in 0..n {
            let mut k = Vec::new();
            let val = format!("tok-{:06}-needle{}", n - i, i % 100);
            model::encode_key(&mut [(model::NAME, "m"), ("k", &val)], &mut k)?;
            c.insert(fingerprint(&k), &k)?;
        }
        let f = Matcher {
            name: "k".into(),
            op: 2,
            value: ".*needle42.*".into(),
        }
        .compile()?;
        // Hammer the exact same cold label from 32 parallel Rayon tasks simultaneously
        // (both `ensure_sorted` via `par_sort_unstable_by` and `ensure_trigram` via `build_parallel`).
        let results: Vec<(usize, usize)> = (0..32)
            .into_par_iter()
            .map(|i| {
                if i % 2 == 0 {
                    let ids = c.matching(std::slice::from_ref(&f), n);
                    (ids.len(), 0)
                } else {
                    let mut count = 0usize;
                    let _ = c.try_for_each_label_value_sorted("k", |_, _, _| {
                        count += 1;
                        if count == 50 {
                            Ok(ControlFlow::Break(()))
                        } else {
                            Ok(ControlFlow::Continue(()))
                        }
                    });
                    (0, count)
                }
            })
            .collect();
        for (idx, (m_cnt, s_cnt)) in results.into_iter().enumerate() {
            if idx % 2 == 0 {
                assert_eq!(m_cnt, 100);
            } else {
                assert_eq!(s_cnt, 50);
            }
        }
        Ok(())
    }

    #[test]
    fn zmps0003_lazy_mmap_persisted_trigram_and_catalog_snapshot_restore() -> Result<()> {
        let n = 22_000usize; // > TRIGRAM_THRESHOLD (4096) and > SHARD_VALUES (16384)
        let mut src = Catalog::with_capacity(n);
        for i in 0..n {
            let mut k = Vec::new();
            let metric = if i < 12_000 { "m_one" } else { "m_two" };
            let high = if i % 2_000 == 0 {
                format!("pfx-deadbeef-{i:06}")
            } else if i % 3_000 == 0 {
                format!("pfx-cafebabe-{i:06}")
            } else {
                format!("val-{i:06x}-end")
            };
            let mut labels = vec![
                (model::NAME, metric),
                ("high", &high as &str),
                ("zone", ["a", "b", "c"][i % 3]),
            ];
            if i >= 12_000 {
                labels.push(("only_two", &high));
            }
            model::encode_key(&mut labels, &mut k)?;
            src.insert(fingerprint(&k), &k)?;
        }
        let expected_crc = src.key_crc_digest();
        let image = src.index_image()?.expect("ZMPS0003 image");
        assert!(image.has_catalog_snapshot());
        assert_eq!(image.prefix_crc(), expected_crc);

        let idx_path =
            std::env::temp_dir().join(format!("zm_p1_zmps0003_{}.idx", std::process::id()));
        std::fs::write(&idx_path, &image.bytes)?;

        // Restore full Catalog directly from mmap ZMPS0003 without replaying series.log.
        let opened = IndexImage::open(&idx_path).expect("mmap open");
        assert!(opened.has_catalog_snapshot());
        assert_eq!(opened.prefix_crc(), expected_crc);
        let mut restored = opened.restore_catalog(expected_crc)?;
        assert_eq!(restored.len(), n);
        assert_eq!(restored.indexed_on_open(), n);
        assert_eq!(restored.key_crc_digest(), expected_crc);

        // High-card labels stay lazy mmap-backed (0 eager posting decode); low-card hydrated.
        let nid_high = restored.name_id("high").unwrap();
        let nid_zone = restored.name_id("zone").unwrap();
        assert!(restored.postings[nid_high as usize].as_lazy().is_some());
        assert!(restored.postings[nid_zone as usize].as_lazy().is_none());

        // Cold substring / negative / prefix / HIR any_of / exact / sorted limit=50 directly on mmap.
        for case in [
            vec![(model::NAME, 0, "m_one"), ("high", 2, ".*deadbeef.*")],
            vec![(model::NAME, 0, "m_one"), ("high", 3, ".*000.*")],
            vec![(model::NAME, 0, "m_one"), ("high", 2, "pfx-.*")],
            vec![
                (model::NAME, 0, "m_one"),
                ("high", 2, ".*(deadbeef|cafebabe).*"),
            ],
            vec![("high", 0, "pfx-deadbeef-002000")],
        ] {
            let filters: Vec<_> = case
                .iter()
                .map(|&(name, op, val)| {
                    Matcher {
                        name: name.into(),
                        op,
                        value: val.into(),
                    }
                    .compile()
                    .unwrap()
                })
                .collect();
            assert_eq!(
                restored.matching(&filters, n),
                src.matching(&filters, n),
                "lazy mmap mismatch for {case:?}"
            );
        }
        // Still lazy after all read queries!
        assert!(restored.postings[nid_high as usize].as_lazy().is_some());

        let mut sorted_50 = Vec::new();
        let _ = restored.try_for_each_label_value_sorted("high", |v, _, _| {
            sorted_50.push(v.to_owned());
            if sorted_50.len() == 50 {
                Ok(ControlFlow::Break(()))
            } else {
                Ok(ControlFlow::Continue(()))
            }
        })?;
        assert_eq!(sorted_50.len(), 50);
        assert!(sorted_50.windows(2).all(|w| w[0] < w[1]));

        // Live append + trailing recovery matches fresh `src` key_crc & query results identically!
        for i in n..n + 30 {
            let mut k = Vec::new();
            let high = if i == n + 5 {
                "aaa-live-deadbeef".to_owned()
            } else {
                format!("zzz-live-{i}")
            };
            model::encode_key(
                &mut [(model::NAME, "m_one"), ("high", &high), ("zone", "a")],
                &mut k,
            )?;
            let h = fingerprint(&k);
            src.insert(h, &k)?;
            restored.insert(h, &k)?;
        }
        assert_eq!(restored.key_crc_digest(), src.key_crc_digest());
        let f_sub = [Matcher {
            name: "high".into(),
            op: 2,
            value: ".*deadbeef.*".into(),
        }
        .compile()?];
        assert_eq!(
            restored.matching(&f_sub, restored.len()),
            src.matching(&f_sub, src.len())
        );

        // Wrong prefix CRC rejects restore_catalog cleanly.
        let wrong = IndexImage::open(&idx_path).expect("open");
        assert!(wrong.restore_catalog(expected_crc ^ 1).is_err());

        // Single-bit corruption in header, directory, shard, trigram, or catalog snapshot fails open().
        let len = image.bytes.len();
        for pos in [12usize, 20, 48, len / 3, (len * 2) / 3, len - 8] {
            let mut bad = image.bytes.clone();
            bad[pos] ^= 0x42;
            std::fs::write(&idx_path, &bad)?;
            assert!(
                IndexImage::open(&idx_path).is_none(),
                "corruption at byte {pos}/{len} must be rejected"
            );
        }
        let _ = std::fs::remove_file(&idx_path);
        Ok(())
    }

    #[test]
    fn q92_uncompressed_presence_disjointness_at_1m_series() -> Result<()> {
        // Reproduce exact Q92 container-boundary geometry at 1,000,000 series:
        // Series [0..300_000) belong to metric A (sharing container #4 at 262,144..327,679),
        // Series [300_000..1_000_000) belong to metric B with 15 distinct labels.
        let mut metric_a = RoaringBitmap::new();
        metric_a.insert_range(0..300_000u32);
        // Keep metric_a as uncompressed BitmapStore (like Postings::Large).

        // Build 15 disjoint presence bitmaps (series 300_000..1_000_000) serialized with
        // optimize() on disk and decompressed via remove_run_compression() on load.
        let mut loaded_presence = Vec::with_capacity(15);
        for _ in 0..15 {
            let mut bmp = RoaringBitmap::new();
            bmp.insert_range(300_000..1_000_000u32);
            bmp.optimize();
            let mut buf = Vec::new();
            bmp.serialize_into(&mut buf)?;
            let mut restored = RoaringBitmap::deserialize_from(&buf[..])?;
            restored.remove_run_compression();
            loaded_presence.push(restored);
        }

        let start = std::time::Instant::now();
        let mut hits = 0usize;
        for p in &loaded_presence {
            if !p.is_disjoint(&metric_a) {
                hits += 1;
            }
        }
        let elapsed = start.elapsed();
        assert_eq!(hits, 0);
        // Even in debug builds, uncompressed BitmapStore word-AND disjointness across 15
        // 700k-series bitmaps finishes in microseconds (vs >5ms with IntervalStore).
        assert!(
            elapsed.as_millis() < 20,
            "15x 1M-series presence disjointness took {elapsed:?} (expected sub-ms in release)"
        );
        Ok(())
    }

    #[test]
    fn snapshot_string_pool_rejects_split_utf8_and_duplicates() -> Result<()> {
        // Split 2-byte UTF-8 sequence 'é' ([0xC3, 0xA9]) across two adjacent 1-byte spans:
        // whole-page from_utf8 would pass, so per-string char-boundary check must reject it.
        let split_lens = [1u16.to_le_bytes(), 1u16.to_le_bytes()].concat();
        let split_raw = [0xC3u8, 0xA9u8];
        assert!(
            StringPool::from_snapshot_bytes(&split_lens, &split_raw).is_err(),
            "split UTF-8 codepoint across snapshot spans must be rejected"
        );

        // Duplicate strings in snapshot must be rejected cleanly.
        let dup_lens = [3u16.to_le_bytes(), 3u16.to_le_bytes()].concat();
        let dup_raw = b"foofoo";
        assert!(
            StringPool::from_snapshot_bytes(&dup_lens, dup_raw).is_err(),
            "duplicate snapshot strings must be rejected"
        );

        // Valid multi-byte UTF-8 strings on proper boundaries succeed.
        let ok_raw = "é主机";
        let ok_lens = [2u16.to_le_bytes(), 6u16.to_le_bytes()].concat();
        let pool = StringPool::from_snapshot_bytes(&ok_lens, ok_raw.as_bytes())?;
        assert_eq!(pool.len(), 2);
        assert_eq!(pool.get_str(0), "é");
        assert_eq!(pool.get_str(1), "主机");
        Ok(())
    }
}
