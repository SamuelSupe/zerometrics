use anyhow::{Result, bail, ensure};
use hashbrown::{HashMap, HashTable, hash_table::Entry};
use rayon::prelude::*;
use regex::Regex;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::{
    borrow::Cow,
    cmp::Ordering,
    collections::{BTreeMap, BinaryHeap},
    ops::ControlFlow,
    sync::Arc,
};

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
use keys::{Keys, PushPairs};
pub use plan::{MatcherPlan, analyze_regex_plan, contains_bytes, normalize_re2_pattern};
pub use postings::Postings;
use trigram::TRIGRAM_THRESHOLD;
use values::LabelIndex;

const SMALL_IDS: usize = 128;
const PAR_REGEX_SLOTS: usize = 4_096;
const PAR_REGEX_CHUNK: usize = 1_024;
const PAR_REGEX_WAVE: usize = 65_536;
pub const ID_SHARDS: usize = 64;
pub type NameId = u32;
pub type ValueId = u32;

type RegexCacheState = (
    HashMap<String, Arc<Regex>>,
    std::collections::VecDeque<String>,
);

fn cached_regex(pattern: &str) -> Option<Arc<Regex>> {
    static CACHE: std::sync::OnceLock<parking_lot::Mutex<RegexCacheState>> =
        std::sync::OnceLock::new();
    const MAX_CACHED_REGEX: usize = 256;
    let lock = CACHE.get_or_init(|| {
        parking_lot::Mutex::new((HashMap::new(), std::collections::VecDeque::new()))
    });
    if let Some(rx) = lock.lock().0.get(pattern).cloned() {
        return Some(rx);
    }
    let compiled = Arc::new(Regex::new(&normalize_re2_pattern(pattern)).ok()?);
    let mut g = lock.lock();
    if let Some(rx) = g.0.get(pattern).cloned() {
        return Some(rx);
    }
    if g.0.len() >= MAX_CACHED_REGEX
        && let Some(old) = g.1.pop_front()
    {
        g.0.remove(&old);
    }
    g.1.push_back(pattern.to_owned());
    g.0.insert(pattern.to_owned(), compiled.clone());
    Some(compiled)
}

fn union_singles_and_multi<'a>(
    mut singles: Vec<SeriesId>,
    mut multi: Vec<Cow<'a, Postings>>,
) -> Cow<'a, Postings> {
    if singles.is_empty() {
        return Postings::union(multi);
    }
    if singles.len() >= 8_192 {
        singles.par_sort_unstable();
    } else {
        singles.sort_unstable();
    }
    singles.dedup();
    if multi.is_empty() {
        return Cow::Owned(Postings::from_sorted_ids(singles));
    }
    let multi_has_large = multi
        .iter()
        .any(|p| matches!(p.as_ref(), Postings::Large(_)));
    let total_est = singles.len() + multi.iter().map(|p| p.len()).sum::<usize>();
    if singles.len() > SMALL_IDS || multi_has_large || total_est > 8_192 {
        let mut bits = RoaringBitmap::from_sorted_iter(singles).expect("sorted unique");
        for p in multi {
            match p.as_ref() {
                Postings::Large(b) => bits |= b.as_ref(),
                _ => bits.extend(p.iter()),
            }
        }
        Cow::Owned(Postings::Large(Box::new(bits)))
    } else {
        multi.push(Cow::Owned(Postings::from_sorted_ids(singles)));
        Postings::union(multi)
    }
}

#[inline]
pub fn id_shard_index(hash: u64) -> usize {
    (hash >> 58) as usize
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatEntry {
    pub name: String,
    pub value: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HeadStats {
    pub num_series: usize,
    pub num_label_pairs: usize,
    pub chunk_count: usize,
    pub min_time: i64,
    pub max_time: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TsdbStatus {
    pub head_stats: HeadStats,
    pub series_count_by_metric_name: Vec<StatEntry>,
    pub label_value_count_by_label_name: Vec<StatEntry>,
    pub memory_in_bytes_by_label_name: Vec<StatEntry>,
    pub series_count_by_label_value_pair: Vec<StatEntry>,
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
            .then(|| Regex::new(&normalize_re2_pattern(&self.value)))
            .transpose()?
            .map(Arc::new);
        Ok(Filter { matcher: self, re })
    }
}
impl Filter {
    pub fn matches(&self, v: &str) -> bool {
        let eq = self
            .re
            .as_ref()
            .map_or_else(|| self.matcher.value == v, |r| r.is_match(v));
        eq ^ (self.matcher.op & 1 != 0)
    }
}

type Residual = (
    usize,
    NameId,
    bool,
    HashMap<ValueId, bool, foldhash::fast::RandomState>,
);
struct PlanState<'a> {
    inc: Vec<Cow<'a, Postings>>,
    exc: Vec<Cow<'a, Postings>>,
    res: Vec<Residual>,
    bound: usize,
}
impl PlanState<'_> {
    fn single_within(&self, vis: usize) -> bool {
        self.res.is_empty()
            && self.exc.is_empty()
            && self.inc.len() == 1
            && self.inc[0].max_id().is_none_or(|m| (m as usize) < vis)
    }
}

pub struct Catalog {
    names: StringPool,
    values: StringPool,
    name_order: Vec<NameId>,
    keys: Keys,
    ids: Box<[HashTable<(u64, SeriesId)>; ID_SHARDS]>,
    postings: Vec<LabelIndex>,
    metric_name_id: Option<NameId>,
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
    fn new_ids(cap: usize) -> Box<[HashTable<(u64, SeriesId)>; ID_SHARDS]> {
        Box::new(std::array::from_fn(|_| HashTable::with_capacity(cap)))
    }
    pub fn with_capacity(n: usize) -> Self {
        let cap = if n == 0 {
            0
        } else {
            n / ID_SHARDS + (n / (ID_SHARDS * 8)).max(16)
        };
        Self {
            names: StringPool::with_capacity(64),
            values: StringPool::with_capacity(n.saturating_add(n / 2)),
            name_order: Vec::with_capacity(64),
            keys: Keys::with_capacity(n),
            ids: Self::new_ids(cap),
            postings: Vec::with_capacity(64),
            metric_name_id: None,
            key_crc: crc32fast::Hasher::new(),
            indexed_on_open: 0,
            index_attempt: std::sync::atomic::AtomicUsize::new(0),
            metadata: BTreeMap::new(),
        }
    }
    fn from_restored_snapshot(
        names: StringPool,
        values: StringPool,
        keys: Keys,
        ids: Box<[HashTable<(u64, SeriesId)>; ID_SHARDS]>,
        postings: Vec<LabelIndex>,
        key_crc: crc32fast::Hasher,
        through: usize,
    ) -> Self {
        let mut name_order: Vec<NameId> = (0..names.len() as NameId).collect();
        name_order.sort_unstable_by(|&a, &b| names.get_bytes(a).cmp(names.get_bytes(b)));
        let metric_name_id = names.get(model::NAME);
        Self {
            names,
            values,
            name_order,
            keys,
            ids,
            postings,
            metric_name_id,
            key_crc,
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
    pub fn find(&self, hash: u64, key: &[u8]) -> Option<SeriesId> {
        let eq = |&(h, id): &(u64, SeriesId)| {
            h == hash && self.keys.equals(id, &self.names, &self.values, key)
        };
        self.ids[id_shard_index(hash)]
            .find(hash, eq)
            .map(|&(_, id)| id)
    }
    pub fn find_batch(&self, q: &[(u64, &[u8])]) -> Vec<Option<SeriesId>> {
        q.par_iter()
            .with_min_len(1_024)
            .map(|&(h, k)| self.find(h, k))
            .collect()
    }
    pub fn key_equals(&self, id: SeriesId, raw: &[u8]) -> bool {
        self.keys.equals(id, &self.names, &self.values, raw)
    }
    pub fn key(&self, id: SeriesId) -> KeyBytes {
        self.keys.decode_small(id, &self.names, &self.values)
    }
    pub fn key_into(&self, id: SeriesId, out: &mut Vec<u8>) {
        self.keys.decode_into(id, &self.names, &self.values, out);
    }
    pub fn label(&self, id: SeriesId, name: &str) -> &str {
        self.names
            .get(name)
            .and_then(|n| self.keys.label_value_id(id, n))
            .map_or("", |v| self.values.get_str(v))
    }
    pub fn name_id(&self, name: &str) -> Option<NameId> {
        self.names.get(name)
    }
    pub fn metric_name_id(&self) -> Option<NameId> {
        self.metric_name_id
    }
    pub fn name_str(&self, id: NameId) -> &str {
        self.names.get_str(id)
    }
    pub fn value_id(&self, value: &str) -> Option<ValueId> {
        self.values.get(value)
    }
    pub fn value_str(&self, id: ValueId) -> &str {
        self.values.get_str(id)
    }
    pub fn value_count(&self) -> usize {
        self.values.len()
    }
    pub fn series_label_value_id(&self, id: SeriesId, name: NameId) -> Option<ValueId> {
        self.keys.label_value_id(id, name)
    }
    pub fn series_label_value_ids(
        &self,
        id: SeriesId,
        names: &[NameId],
        out: &mut [Option<ValueId>],
    ) {
        self.keys.label_value_ids(id, names, out);
    }
    pub fn for_each_series_pair(&self, id: SeriesId, f: impl FnMut(NameId, ValueId)) {
        self.keys.for_each_pair(id, f);
    }
    pub fn series_pairs_into(&self, id: SeriesId, out: &mut Vec<(NameId, ValueId)>) {
        self.series_pairs_without(id, &[], false, out);
    }
    pub fn series_pairs_without(
        &self,
        id: SeriesId,
        exclude: &[NameId],
        drop_name: bool,
        out: &mut Vec<(NameId, ValueId)>,
    ) {
        out.clear();
        let mn = self.metric_name_id;
        self.keys.for_each_pair(id, |n, v| {
            if !(drop_name && Some(n) == mn) && !exclude.contains(&n) {
                out.push((n, v));
            }
        });
    }
    pub fn name_cmp(&self, a: NameId, b: NameId) -> Ordering {
        if a == b {
            Ordering::Equal
        } else {
            self.names.get_bytes(a).cmp(self.names.get_bytes(b))
        }
    }
    pub fn encode_pairs_into(&self, pairs: &[(NameId, ValueId)], out: &mut Vec<u8>) {
        out.clear();
        for &(n, v) in pairs {
            keys::push_kv(self.names.get_bytes(n), self.values.get_bytes(v), |s| {
                out.extend_from_slice(s)
            });
        }
    }
    pub fn encode_pairs_sorted_into(&self, pairs: &[(NameId, ValueId)], out: &mut Vec<u8>) {
        if pairs
            .windows(2)
            .all(|w| self.names.get_bytes(w[0].0) < self.names.get_bytes(w[1].0))
        {
            return self.encode_pairs_into(pairs, out);
        }
        let mut s: SmallVec<[(NameId, ValueId); 16]> = SmallVec::from_slice(pairs);
        s.sort_unstable_by(|a, b| self.name_cmp(a.0, b.0));
        self.encode_pairs_into(&s, out);
    }
    fn active_label(&self, name: &str) -> Option<&LabelIndex> {
        self.postings
            .get(self.names.get(name)? as usize)
            .filter(|l| !l.is_empty())
    }
    pub fn label_name_postings(&self, name: &str) -> Option<&RoaringBitmap> {
        self.label_name_postings_by_id(self.names.get(name)?)
    }
    pub fn label_name_postings_by_id(&self, name: NameId) -> Option<&RoaringBitmap> {
        self.postings
            .get(name as usize)
            .filter(|l| !l.is_empty())
            .map(LabelIndex::name_postings)
    }
    pub fn label_name_intersects_bitmap(
        &self,
        name: &str,
        bitmap: &RoaringBitmap,
        visible: usize,
    ) -> bool {
        self.active_label(name)
            .is_some_and(|l| l.name_postings_ref().intersects_bitmap(bitmap, visible))
    }
    pub fn is_label_sorted_ready(&self, name: &str) -> bool {
        self.active_label(name)
            .is_none_or(LabelIndex::is_sorted_ready)
    }
    fn push_key_inner(
        &mut self,
        key: &[u8],
        out_pairs: Option<&mut PushPairs>,
    ) -> Result<SeriesId> {
        ensure!(self.len() < model::MAX_SERIES, "series id limit reached");
        let id = self.len() as SeriesId;
        let (ord, post, mn) = (
            &mut self.name_order,
            &mut self.postings,
            &mut self.metric_name_id,
        );
        self.keys.push(
            key,
            &mut self.names,
            &mut self.values,
            out_pairs,
            |nid, names| {
                let nb = names.get_bytes(nid);
                if nb == model::NAME.as_bytes() {
                    *mn = Some(nid);
                }
                ord.insert(ord.partition_point(|&e| names.get_bytes(e) < nb), nid);
                if post.len() <= nid as usize {
                    post.resize_with(nid as usize + 1, LabelIndex::default);
                }
            },
        )?;
        Ok(id)
    }
    fn register_key(
        &mut self,
        hash: u64,
        key: &[u8],
        out: Option<&mut PushPairs>,
    ) -> Result<SeriesId> {
        let id = self.push_key_inner(key, out)?;
        self.update_key_crc_for(key);
        self.ids[id_shard_index(hash)].insert_unique(hash, (hash, id), |&(h, _)| h);
        Ok(id)
    }
    pub fn insert(&mut self, hash: u64, key: &[u8]) -> Result<SeriesId> {
        let mut pairs = PushPairs::new();
        let id = self.register_key(hash, key, Some(&mut pairs))?;
        pairs
            .into_iter()
            .for_each(|(n, v, nw)| self.postings[n as usize].push(id, v, nw, &self.values));
        Ok(id)
    }
    pub fn insert_batch(&mut self, keys: &[(u64, &[u8])]) -> Result<Vec<SeriesId>> {
        let start = self.len();
        let res: Result<Vec<_>> = keys
            .iter()
            .map(|&(h, k)| self.find(h, k).map_or_else(|| self.register(h, k), Ok))
            .collect();
        let end = self.len();
        if !self.postings.is_empty() && end - start >= 1_024 {
            self.index_range_parallel(start, end);
        } else {
            (start..end).for_each(|i| self.index_existing_key(i as SeriesId));
        }
        res
    }
    pub fn register(&mut self, hash: u64, key: &[u8]) -> Result<SeriesId> {
        self.register_key(hash, key, None)
    }
    pub fn append_recovered_key(&mut self, key: &[u8]) -> Result<SeriesId> {
        self.push_key_inner(key, None)
    }
    pub fn update_key_crc_for(&mut self, key: &[u8]) {
        self.key_crc.update(&(key.len() as u16).to_le_bytes());
        self.key_crc.update(key);
    }
    pub fn combine_key_crc(&mut self, other: &crc32fast::Hasher) {
        self.key_crc.combine(other);
    }
    pub fn key_crc_digest(&self) -> u32 {
        self.key_crc.clone().finalize()
    }
    fn insert_shard_entries(
        ids: &mut [HashTable<(u64, SeriesId)>; ID_SHARDS],
        keys: &Keys,
        shards: Vec<Vec<(u64, SeriesId)>>,
    ) -> Result<()> {
        ensure!(shards.len() == ID_SHARDS, "invalid shard count");
        ids.par_iter_mut()
            .zip(shards.into_par_iter())
            .try_for_each(|(tbl, ents)| -> Result<()> {
                tbl.reserve(ents.len(), |&(h, _)| h);
                for (h, id) in ents {
                    ensure!((id as usize) < keys.len(), "series id out of bounds");
                    let eq = |&(eh, eid): &(u64, SeriesId)| eh == h && keys.equals_id(eid, id);
                    let Entry::Vacant(s) = tbl.entry(h, eq, |&(eh, _)| eh) else {
                        bail!("duplicate series definition");
                    };
                    s.insert((h, id));
                }
                Ok(())
            })
    }
    fn install_index(&mut self, through: usize, res: Result<Vec<LabelIndex>>) {
        match res {
            Ok(p) => {
                (self.postings, self.indexed_on_open) = (p, through);
                self.index_attempt
                    .store(through, std::sync::atomic::Ordering::Relaxed);
            }
            Err(e) => tracing::warn!(%e, "will rebuild inverted index"),
        }
    }
    pub fn populate_recovered_ids_with_index(
        &mut self,
        shards: Vec<Vec<(u64, SeriesId)>>,
        saved: Option<(IndexImage, u32)>,
    ) -> Result<()> {
        let (keys, names, values, ids) = (&self.keys, &self.names, &self.values, &mut self.ids);
        let (ids_res, idx_res) = rayon::join(
            || Self::insert_shard_entries(ids, keys, shards),
            || saved.map(|(img, crc)| (img.through, img.decode_prefix(keys, names, values, crc))),
        );
        ids_res?;
        if let Some((through, res)) = idx_res {
            self.install_index(through, res);
        }
        Ok(())
    }
    pub fn populate_recovered_ids_tail(&mut self, shards: Vec<Vec<(u64, SeriesId)>>) -> Result<()> {
        Self::insert_shard_entries(&mut self.ids, &self.keys, shards)
    }
    pub(super) fn index_existing_key(&mut self, id: SeriesId) {
        let (keys, values, postings) = (&self.keys, &self.values, &mut self.postings);
        keys.for_each_pair(id, |nid, vid| {
            postings[nid as usize].push(id, vid, false, values)
        });
    }
    pub fn matching(&self, filters: &[Filter], visible: usize) -> Vec<SeriesId> {
        let ms: Vec<_> = filters.iter().map(|f| f.matcher.clone()).collect();
        self.matching_with(&ms, visible, |i, s| filters[i].matches(s))
    }
    pub fn matching_with(
        &self,
        filters: &[Matcher],
        visible: usize,
        re: impl FnMut(usize, &str) -> bool,
    ) -> Vec<SeriesId> {
        self.try_matching(filters, visible, usize::MAX, re, || Ok(()))
            .expect("unlimited selection")
    }
    fn narrow_slots(&self, li: &LabelIndex, plan: &MatcherPlan) -> Option<Vec<u32>> {
        let (pfx, sfx, req, any) = plan.narrow_parts()?;
        let ok = |vb: &[u8]| {
            pfx.is_none_or(|p| vb.starts_with(p))
                && sfx.is_none_or(|s| vb.ends_with(s))
                && req.iter().all(|r| contains_bytes(vb, r.as_bytes()))
                && (any.is_empty() || any.iter().any(|a| contains_bytes(vb, a.as_bytes())))
        };
        let keep = |s: &u32| ok(self.values.get_bytes(li.slot_val_id(*s)));
        if let Some(p) = pfx {
            let mut slots = Vec::new();
            li.prefix_slots(&self.values, p, &mut slots);
            if slots.len() > 4_096
                && let Some(t) = li.query_trigram(&self.values, |t| t.query_required(req))
            {
                slots.retain(|s| t.contains(*s));
            }
            slots.retain(keep);
            return Some(slots);
        }
        if let Some(bmp) = li.query_trigram(&self.values, |t| {
            match (t.query_required(req), t.query_any_of(any)) {
                (Some(a), Some(b)) => Some(&a & &b),
                (a, b) => a.or(b),
            }
        }) {
            return Some(bmp.iter().filter(keep).collect());
        }
        (li.len() >= TRIGRAM_THRESHOLD).then(|| li.scan_slots_parallel(&self.values, ok))
    }

    fn plan_matchers<'a>(
        &'a self,
        filters: &[Matcher],
        visible: usize,
        re: &mut impl FnMut(usize, &str) -> bool,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<PlanState<'a>>> {
        let (mut inc, mut exc, mut bound, mut res) = (Vec::new(), Vec::new(), visible, Vec::new());
        check()?;
        for m in filters.iter().filter(|m| m.op <= 1) {
            let p = if m.value.is_empty() {
                self.active_label(&m.name)
                    .map(|l| Cow::Borrowed(l.name_postings_ref()))
            } else {
                self.label_postings(&m.name, &m.value)
            };
            match (p, (m.op == 0) ^ m.value.is_empty()) {
                (None, true) => return Ok(None),
                (Some(s), true) => (bound = bound.min(s.len()), inc.push(s)).1,
                (Some(s), false) => exc.push(s),
                _ => {}
            }
        }
        let mut items: SmallVec<[_; 8]> = filters
            .iter()
            .enumerate()
            .filter(|(_, m)| m.op >= 2)
            .map(|(i, m)| (i, m, analyze_regex_plan(&m.value)))
            .collect();
        items.sort_unstable_by_key(|(_, m, p)| (p.cost_rank(), self.label_value_count(&m.name)));
        for (i, m, plan) in items {
            check()?;
            let def = re(i, "");
            let Some(nid) = self
                .names
                .get(&m.name)
                .filter(|&n| !self.postings[n as usize].is_empty())
            else {
                if !def {
                    return Ok(None);
                }
                continue;
            };
            let (li, inner_empty) = (&self.postings[nid as usize], (m.op == 2) == def);
            let np = Cow::Borrowed(li.name_postings_ref());
            match &plan {
                MatcherPlan::MatchAll if m.op == 2 && def => continue,
                MatcherPlan::MatchAll if m.op == 3 && !def => return Ok(None),
                MatcherPlan::Exact(s) if s.is_empty() && m.op == 2 && def => {
                    exc.push(np);
                    continue;
                }
                _ => {}
            }
            let exact_lits = match &plan {
                MatcherPlan::Exact(s) => Some(std::slice::from_ref(s)),
                MatcherPlan::ExactSet(ls) if ls.len() * 4 < li.len() && li.len() > 16 => {
                    Some(ls.as_slice())
                }
                _ => None,
            };
            let mut push_lits = |lits: &[String], want: bool, dst: &mut Vec<Cow<'a, Postings>>| {
                let mut sum = 0;
                for lit in lits.iter().filter(|s| !s.is_empty() || want) {
                    if let Some(vid) = self.values.get(lit)
                        && let Some(p) = li.get_by_val(vid, &self.values)
                        && (re(i, self.values.get_str(vid)) != def) == want
                    {
                        sum += p.len();
                        dst.push(p);
                    }
                }
                sum
            };
            if m.op == 3
                && inner_empty
                && let Some(ls) = exact_lits
            {
                bound = bound.min(np.len());
                inc.push(np);
                push_lits(ls, false, &mut exc);
                continue;
            }
            let (mut singles, mut multi, mut matched_slots) = (Vec::new(), Vec::new(), 0usize);
            let count = if !inner_empty && let Some(ls) = exact_lits {
                let c = push_lits(ls, true, &mut multi);
                matched_slots = multi.len();
                c
            } else {
                let narrowed = (!inner_empty && li.len() > 64 && bound > 64)
                    .then(|| self.narrow_slots(li, &plan))
                    .flatten();
                if narrowed.is_none() && li.len() > (bound / 4).clamp(1, 65_536) {
                    res.push((i, nid, def, HashMap::with_hasher(Default::default())));
                    continue;
                }
                let slot_count = narrowed.as_ref().map_or(li.len(), Vec::len);
                let par_rx = (slot_count >= PAR_REGEX_SLOTS)
                    .then(|| cached_regex(&m.value))
                    .flatten()
                    .filter(|rx| (rx.is_match("") ^ (m.op & 1 != 0)) == def);
                if let Some(rx) = par_rx {
                    let want_match = def ^ (m.op == 2);
                    let mut c = 0usize;
                    let mut over_budget = false;
                    let eval_chunk = |slots_iter: &mut dyn Iterator<Item = u32>| {
                        let mut loc_s = Vec::new();
                        let mut loc_m = Vec::new();
                        let (mut loc_c, mut loc_k) = (0usize, 0usize);
                        for slot in slots_iter {
                            if rx.is_match(self.values.get_str(li.slot_val_id(slot))) == want_match
                            {
                                loc_k += 1;
                                let p = li.slot_postings(slot);
                                if let Postings::One(id) = *p {
                                    loc_s.push(id);
                                    loc_c += 1;
                                } else {
                                    loc_c += p.len();
                                    loc_m.push(p);
                                }
                            }
                        }
                        (loc_s, loc_m, loc_c, loc_k)
                    };
                    let mut off = 0usize;
                    while off < slot_count {
                        check()?;
                        let end = (off + PAR_REGEX_WAVE).min(slot_count);
                        let parts: Vec<_> = match &narrowed {
                            Some(v) => v[off..end]
                                .par_chunks(PAR_REGEX_CHUNK)
                                .map(|ch| eval_chunk(&mut ch.iter().copied()))
                                .collect(),
                            None => {
                                let chunks = (end - off).div_ceil(PAR_REGEX_CHUNK);
                                (0..chunks)
                                    .into_par_iter()
                                    .map(|ci| {
                                        let s = off + ci * PAR_REGEX_CHUNK;
                                        let e = (s + PAR_REGEX_CHUNK).min(end);
                                        eval_chunk(&mut (s as u32..e as u32))
                                    })
                                    .collect()
                            }
                        };
                        let extra_s: usize = parts.iter().map(|p| p.0.len()).sum();
                        singles.reserve(extra_s);
                        for (ls, lm, lc, lk) in parts {
                            singles.extend(ls);
                            multi.extend(lm);
                            c += lc;
                            matched_slots += lk;
                        }
                        if matched_slots > 1 && c > bound.saturating_mul(4) {
                            over_budget = true;
                            break;
                        }
                        off = end;
                    }
                    if over_budget {
                        res.push((i, nid, def, HashMap::with_hasher(Default::default())));
                        continue;
                    }
                    c
                } else {
                    let slots: Box<dyn Iterator<Item = u32>> = match narrowed {
                        Some(v) => Box::new(v.into_iter()),
                        None => Box::new(0..li.len() as u32),
                    };
                    let mut c = 0;
                    for (j, slot) in slots.enumerate() {
                        if j.is_multiple_of(512) {
                            check()?;
                        }
                        if re(i, self.values.get_str(li.slot_val_id(slot))) != def {
                            matched_slots += 1;
                            let p = li.slot_postings(slot);
                            if let Postings::One(id) = *p {
                                singles.push(id);
                                c += 1;
                            } else {
                                c += p.len();
                                multi.push(p);
                            }
                        }
                    }
                    c
                }
            };
            if count == 0 {
                if !def {
                    return Ok(None);
                }
            } else if matched_slots > 1 && count > bound.saturating_mul(4) {
                res.push((i, nid, def, HashMap::with_hasher(Default::default())));
            } else if def {
                exc.push(union_singles_and_multi(singles, multi));
            } else {
                bound = bound.min(count);
                inc.push(union_singles_and_multi(singles, multi));
            }
        }
        inc.sort_unstable_by_key(|s| s.len());
        Ok(Some(PlanState {
            inc,
            exc,
            res,
            bound,
        }))
    }
    fn collapse_large<'a>(
        inc: &mut Vec<Cow<'a, Postings>>,
        exc: &mut Vec<Cow<'a, Postings>>,
        vis: Option<usize>,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Option<RoaringBitmap>> {
        let is_lg = |p: &Cow<'_, Postings>| matches!(p.as_ref(), Postings::Large(_));
        if inc.is_empty()
            || !inc.iter().all(is_lg)
            || (inc.len() == 1 && !exc.iter().any(is_lg) && vis.is_none())
        {
            return Ok(None);
        }
        let mut bits = match (vis, inc.remove(0).as_ref()) {
            (Some(v), p) => p.to_bitmap(v),
            (None, Postings::Large(b)) => (**b).clone(),
            _ => unreachable!(),
        };
        for p in inc.drain(..) {
            check()?;
            if let Postings::Large(b) = p.as_ref() {
                bits &= b.as_ref();
            }
        }
        for p in exc.iter() {
            check()?;
            if let Postings::Large(b) = p.as_ref() {
                bits -= b.as_ref();
            } else if vis.is_some() {
                p.iter().for_each(|id| _ = bits.remove(id));
            }
        }
        if vis.is_some() {
            exc.clear();
        } else {
            exc.retain(|p| !is_lg(p));
        }
        Ok(Some(bits))
    }
    pub fn try_matching_postings<'a>(
        &'a self,
        filters: &[Matcher],
        visible: usize,
        mut re: impl FnMut(usize, &str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Cow<'a, Postings>> {
        let vis = visible.min(self.len());
        let empty = Cow::Owned(Postings::Small(Vec::new()));
        if vis == 0 {
            return Ok(empty);
        }
        let Some(mut st) = self.plan_matchers(filters, vis, &mut re, &mut check)? else {
            return Ok(empty);
        };
        if st.single_within(vis) {
            return Ok(st.inc.pop().unwrap());
        }
        if st.res.is_empty()
            && (st.inc.len() > 1 || !st.exc.is_empty())
            && let Some(bits) =
                Self::collapse_large(&mut st.inc, &mut st.exc, Some(vis), &mut check)?
        {
            return Ok(if bits.is_empty() {
                empty
            } else {
                Cow::Owned(Postings::Large(Box::new(bits)))
            });
        }
        Ok(Cow::Owned(Postings::from_sorted_ids(
            self.finish_matching(st, vis, usize::MAX, &mut re, &mut check)?,
        )))
    }
    pub fn try_matching(
        &self,
        filters: &[Matcher],
        visible: usize,
        limit: usize,
        mut re: impl FnMut(usize, &str) -> bool,
        mut check: impl FnMut() -> Result<()>,
    ) -> Result<Vec<SeriesId>> {
        let vis = visible.min(self.len());
        let Some(st) = self.plan_matchers(filters, vis, &mut re, &mut check)? else {
            return Ok(Vec::new());
        };
        self.finish_matching(st, vis, limit, &mut re, &mut check)
    }
    fn finish_matching(
        &self,
        mut st: PlanState<'_>,
        vis: usize,
        limit: usize,
        re: &mut impl FnMut(usize, &str) -> bool,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Vec<SeriesId>> {
        if st.bound.min(limit) >= 2048
            && let Some(bits) = Self::collapse_large(&mut st.inc, &mut st.exc, None, check)?
        {
            st.bound = st.bound.min(bits.len() as usize);
            st.inc.push(Cow::Owned(Postings::Large(Box::new(bits))));
        }
        if st.single_within(vis) {
            ensure!(
                st.inc[0].len() <= limit,
                model::SelectionLimit::Series(limit)
            );
            return Ok(st.inc[0].iter().collect());
        }
        let (mut cur, mut tmp, mut used, mut small) = ([0; SMALL_IDS], [0; SMALL_IDS], 1, None);
        if st.bound.min(limit) >= 16
            && let Some(Postings::Small(a)) = st.inc.first().map(Cow::as_ref)
            && a.len() <= SMALL_IDS
        {
            let mut len = a.len();
            if let Some(Postings::Small(b)) = st.inc.get(1).map(Cow::as_ref)
                && b.len() <= SMALL_IDS
            {
                len = crate::kernel::postings::intersect(a, b, &mut cur);
                (st.bound, used, small) = (st.bound.min(len), 2, Some(len));
            }
            if len >= 16
                && st
                    .exc
                    .iter()
                    .any(|p| matches!(p.as_ref(), Postings::Small(e) if e.len() >= 16))
            {
                for p in &st.exc {
                    if let Postings::Small(ex) = p.as_ref()
                        && len > 0
                    {
                        let src = if small.is_some() { &cur[..len] } else { a };
                        len = crate::kernel::postings::diff(src, ex, &mut tmp);
                        std::mem::swap(&mut cur, &mut tmp);
                        small = Some(len);
                    }
                }
                st.exc.retain(|p| !matches!(p.as_ref(), Postings::Small(_)));
                st.bound = st.bound.min(len);
            }
        }
        let cands: Box<dyn Iterator<Item = SeriesId> + '_> = match (small, st.inc.first()) {
            (Some(n), _) => Box::new(cur[..n].iter().copied()),
            (None, Some(p)) => p.iter(),
            (None, None) => Box::new(0..vis as SeriesId),
        };
        let mut ids = Vec::with_capacity(st.bound.min(limit).min(128_000));
        for (j, id) in cands.take_while(|&id| (id as usize) < vis).enumerate() {
            if j % 4096 == 0 {
                check()?;
            }
            if st.inc.iter().skip(used).any(|s| !s.contains(id))
                || st.exc.iter().any(|s| s.contains(id))
            {
                continue;
            }
            let ok = st.res.iter_mut().all(|(idx, nid, empty, cache)| {
                self.keys.label_value_id(id, *nid).map_or(*empty, |vid| {
                    *cache
                        .entry(vid)
                        .or_insert_with(|| re(*idx, self.values.get_str(vid)))
                })
            });
            if ok {
                ensure!(ids.len() < limit, model::SelectionLimit::Series(limit));
                ids.push(id);
            }
        }
        Ok(ids)
    }
    pub fn label_stats(&self) -> Vec<(&str, usize)> {
        let mut cs: Vec<_> = self
            .label_names()
            .map(|n| (n, self.label_value_count(n)))
            .collect();
        cs.sort_unstable_by_key(|x| std::cmp::Reverse(x.1));
        cs
    }
    pub fn label_names(&self) -> impl Iterator<Item = &str> {
        self.name_order
            .iter()
            .filter(|&&n| !self.postings[n as usize].is_empty())
            .map(|&n| self.names.get_str(n))
    }
    pub fn label_name_count(&self) -> usize {
        self.postings.iter().filter(|l| !l.is_empty()).count()
    }
    pub fn label_value_count(&self, name: &str) -> usize {
        self.names
            .get(name)
            .map_or(0, |n| self.postings[n as usize].len())
    }
    pub fn has_label_value(&self, name: &str, value: &str) -> bool {
        let (Some(nid), Some(vid)) = (self.names.get(name), self.values.get(value)) else {
            return false;
        };
        self.postings[nid as usize].contains_value(vid, &self.values)
    }
    pub fn metric_series_count(&self, metric: &str) -> usize {
        let (Some(nid), Some(vid)) = (self.metric_name_id, self.values.get(metric)) else {
            return 0;
        };
        self.postings[nid as usize].value_series_count(vid, &self.values)
    }
    pub fn try_for_each_label_value_sorted<'a, B>(
        &'a self,
        name: &str,
        f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        self.try_for_each_label_value_sorted_from(name, None, f)
    }
    pub fn try_for_each_label_value_sorted_from<'a, B>(
        &'a self,
        name: &str,
        after: Option<&[u8]>,
        f: impl FnMut(&'a str, SeriesId, Option<&Postings>) -> Result<ControlFlow<B>>,
    ) -> Result<ControlFlow<B>> {
        match self.names.get(name) {
            Some(n) => self.postings[n as usize].try_for_each_sorted_from(&self.values, after, f),
            None => Ok(ControlFlow::Continue(())),
        }
    }
    pub fn label_postings(&self, name: &str, value: &str) -> Option<Cow<'_, Postings>> {
        self.active_label(name)?
            .get_by_val(self.values.get(value)?, &self.values)
    }
    pub fn metric_names(&self) -> impl Iterator<Item = &str> {
        let li = self.metric_name_id.map(|n| &self.postings[n as usize]);
        (0..li.map_or(0, LabelIndex::len) as u32)
            .map(move |s| self.values.get_str(li.unwrap().slot_val_id(s)))
    }
    pub fn has_metric_before(&self, name: &str, visible: usize) -> bool {
        self.label_postings(model::NAME, name)
            .and_then(|s| s.iter().next())
            .is_some_and(|id| (id as usize) < visible)
    }
    pub fn label_pairs(&self) -> usize {
        self.postings.iter().map(LabelIndex::len).sum()
    }
    pub fn top_metrics(&self, n: usize) -> Vec<(&str, usize)> {
        let mut ms = self
            .metric_name_id
            .map(|m| self.postings[m as usize].collect_value_counts(&self.values))
            .unwrap_or_default();
        ms.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        ms.truncate(n);
        ms
    }
    pub fn tsdb_status(&self, top_n: usize) -> TsdbStatus {
        let head_stats = HeadStats {
            num_series: self.len(),
            num_label_pairs: self.label_pairs(),
            chunk_count: 0,
            min_time: 0,
            max_time: 0,
        };
        if top_n == 0 {
            return TsdbStatus {
                head_stats,
                ..TsdbStatus::default()
            };
        }

        let series_count_by_metric_name: Vec<StatEntry> = self
            .top_metrics(top_n)
            .into_iter()
            .map(|(name, value)| StatEntry {
                name: name.to_owned(),
                value: value as u64,
            })
            .collect();

        #[derive(Eq, PartialEq)]
        struct WorstFirst<'a> {
            count: u64,
            name: &'a str,
            value: &'a str,
        }
        impl Ord for WorstFirst<'_> {
            fn cmp(&self, other: &Self) -> Ordering {
                other
                    .count
                    .cmp(&self.count)
                    .then_with(|| (self.name, self.value).cmp(&(other.name, other.value)))
            }
        }
        impl PartialOrd for WorstFirst<'_> {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let mut label_counts: Vec<(&str, u64)> = Vec::with_capacity(self.name_order.len());
        let mut label_mem: Vec<(&str, u64)> = Vec::with_capacity(self.name_order.len());
        let mut pair_heap: BinaryHeap<WorstFirst<'_>> =
            BinaryHeap::with_capacity(top_n.saturating_add(1));

        for &nid in &self.name_order {
            let li = &self.postings[nid as usize];
            if li.is_empty() {
                continue;
            }
            let name = self.names.get_str(nid);
            label_counts.push((name, li.len() as u64));
            label_mem.push((name, li.memory_bytes(name.len(), &self.values)));
            li.for_each_value_count(|vid, cnt| {
                let cand = WorstFirst {
                    count: cnt as u64,
                    name,
                    value: self.values.get_str(vid),
                };
                if pair_heap.len() < top_n {
                    pair_heap.push(cand);
                } else if let Some(worst) = pair_heap.peek()
                    && cand < *worst
                {
                    pair_heap.pop();
                    pair_heap.push(cand);
                }
            });
        }

        label_counts.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        label_counts.truncate(top_n);
        let label_value_count_by_label_name = label_counts
            .into_iter()
            .map(|(name, value)| StatEntry {
                name: name.to_owned(),
                value,
            })
            .collect();

        label_mem.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        label_mem.truncate(top_n);
        let memory_in_bytes_by_label_name = label_mem
            .into_iter()
            .map(|(name, value)| StatEntry {
                name: name.to_owned(),
                value,
            })
            .collect();

        let mut pairs: Vec<StatEntry> = pair_heap
            .into_iter()
            .map(|entry| StatEntry {
                name: format!("{}={}", entry.name, entry.value),
                value: entry.count,
            })
            .collect();
        pairs.sort_unstable_by(|a, b| b.value.cmp(&a.value).then_with(|| a.name.cmp(&b.name)));

        TsdbStatus {
            head_stats,
            series_count_by_metric_name,
            label_value_count_by_label_name,
            memory_in_bytes_by_label_name,
            series_count_by_label_value_pair: pairs,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::fingerprint;
    use crate::prop;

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
        assert_eq!(restored.metric_series_count("probe"), 196);
        assert_eq!(restored.metric_series_count("missing"), 0);
        assert!(restored.has_label_value("host", "主机65"));
        assert!(!restored.has_label_value("host", "absent"));
        let status = restored.tsdb_status(5);
        assert_eq!(status.head_stats.num_series, 196);
        assert_eq!(status.head_stats.num_label_pairs, restored.label_pairs());
        assert_eq!(status.series_count_by_metric_name[0].name, "probe");
        assert_eq!(status.series_count_by_metric_name[0].value, 196);
        assert!(
            status
                .series_count_by_label_value_pair
                .iter()
                .any(|e| e.name == "__name__=probe" && e.value == 196)
        );
        assert!(
            status
                .series_count_by_label_value_pair
                .iter()
                .any(|e| e.name == "host=主机65" && e.value == 131)
        );
        assert!(
            status
                .memory_in_bytes_by_label_name
                .iter()
                .any(|e| e.name == "a" && e.value >= 65_001)
        );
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
            let (host, group, role, id_s) = (
                format!("h{}", i % 10),
                format!("g{}", i % 4),
                format!("r{}", i % 8),
                i.to_string(),
            );
            model::encode_key(
                &mut [
                    (model::NAME, "req"),
                    ("host", &host),
                    ("group", &group),
                    ("role", &role),
                    ("id", &id_s),
                ],
                &mut k,
            )
            .unwrap();
            c.insert(fingerprint(&k), &k).unwrap();
        }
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

        let nid_name = c.metric_name_id().expect("__name__");
        assert_eq!(c.name_id(model::NAME), Some(nid_name));
        assert_eq!(c.name_str(nid_name), model::NAME);
        let (nid_reg, nid_a, nid_eph) = (
            c.name_id("region").unwrap(),
            c.name_id("tag_a").unwrap(),
            c.name_id("ephemeral_only").unwrap(),
        );
        let mut out_vids = [None; 3];
        c.series_label_value_ids(0, &[nid_name, nid_reg, nid_eph], &mut out_vids);
        assert_eq!(c.value_str(out_vids[0].unwrap()), "metric_alpha");
        assert_eq!(c.value_str(out_vids[1].unwrap()), "east");
        assert_eq!(out_vids[2], None);
        assert_eq!(c.value_id("metric_alpha"), out_vids[0]);
        assert!(c.value_count() >= n);
        let (mut pairs, mut reencoded, mut without) = (Vec::new(), Vec::new(), Vec::new());
        c.series_pairs_into(0, &mut pairs);
        c.encode_pairs_into(&pairs, &mut reencoded);
        assert_eq!(reencoded, raw_keys[0]);
        let mut reversed = pairs.clone();
        reversed.reverse();
        c.encode_pairs_sorted_into(&reversed, &mut reencoded);
        assert_eq!(reencoded, raw_keys[0]);
        c.series_pairs_without(0, &[nid_reg], true, &mut without);
        assert!(
            without
                .iter()
                .all(|&(nid, _)| nid != nid_name && nid != nid_reg)
        );
        assert_eq!(c.name_cmp(nid_name, nid_reg), Ordering::Less);
        assert_eq!(
            c.series_label_value_id(60_000, nid_a),
            c.series_label_value_id(60_000, nid_eph)
        );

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

        for case in [
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_a", 2, ".*deadbeef.*"),
            ],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_b", 2, ".*00042.*")],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_b", 3, ".*000.*")],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_a", 2, "alpha-.*")],
            vec![(model::NAME, 0, "metric_alpha"), ("tag_a", 2, ".*-v13")],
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
            vec![
                (model::NAME, 0, "metric_alpha"),
                ("tag_b", 2, "(?i)grp-0001[0-5]"),
            ],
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

        let (mut first_100, mut visited) = (Vec::new(), 0usize);
        let _ = c.try_for_each_label_value_sorted("tag_a", |v, _, _| {
            visited += 1;
            first_100.push(v.to_owned());
            Ok(if first_100.len() == 100 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        })?;
        assert_eq!(visited, 100);
        assert!(first_100.windows(2).all(|w| w[0] < w[1]));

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

        let image = c.index_image()?.expect("ZMPS0003 image");
        let idx_path =
            std::env::temp_dir().join(format!("zm_p1_sharded_test_{}.idx", std::process::id()));
        std::fs::write(&idx_path, &image.bytes)?;
        let opened = IndexImage::open(&idx_path).expect("mmap open");
        assert_eq!(opened.through, c.len());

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

        for flip_pos in [10usize, 20, 32, image.bytes.len() - 10] {
            let mut bad = image.bytes.clone();
            bad[flip_pos] ^= 0x55;
            std::fs::write(&idx_path, &bad)?;
            assert!(IndexImage::open(&idx_path).is_none());
        }
        let _ = std::fs::remove_file(&idx_path);

        let mut bad_key = Vec::new();
        bad_key.extend_from_slice(&8u16.to_le_bytes());
        bad_key.extend_from_slice(&2u16.to_le_bytes());
        bad_key.extend_from_slice(b"__name__");
        bad_key.extend_from_slice(&[0xFF, 0xFE]);
        let names_before = restored.names.len();
        assert!(restored.insert(fingerprint(&bad_key), &bad_key).is_err());
        assert_eq!(
            restored.names.len(),
            names_before,
            "failed insert must not leak names"
        );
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
        let results: Vec<(usize, usize)> = (0..32)
            .into_par_iter()
            .map(|i| {
                if i % 2 == 0 {
                    (c.matching(std::slice::from_ref(&f), n).len(), 0)
                } else {
                    let mut count = 0usize;
                    let _ = c.try_for_each_label_value_sorted("k", |_, _, _| {
                        count += 1;
                        Ok(if count == 50 {
                            ControlFlow::Break(())
                        } else {
                            ControlFlow::Continue(())
                        })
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
        let n = 22_000usize;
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

        let opened = IndexImage::open(&idx_path).expect("mmap open");
        let mut restored = opened.restore_catalog(expected_crc)?;
        assert_eq!(restored.len(), n);
        assert_eq!(restored.indexed_on_open(), n);
        assert_eq!(restored.key_crc_digest(), expected_crc);

        let (nid_high, nid_zone) = (
            restored.name_id("high").unwrap(),
            restored.name_id("zone").unwrap(),
        );
        assert!(
            restored.postings[nid_high as usize]
                .as_lazy()
                .is_some_and(|l| l.trigram_mmap.is_some())
        );
        assert!(
            restored.postings[nid_zone as usize]
                .as_lazy()
                .is_some_and(|l| l.trigram_mmap.is_none())
        );

        for case in [
            vec![(model::NAME, 0, "m_one"), ("high", 2, ".*deadbeef.*")],
            vec![(model::NAME, 0, "m_one"), ("high", 2, ".*-end")],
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
        assert!(restored.postings[nid_high as usize].as_lazy().is_some());

        let mut sorted_50 = Vec::new();
        let _ = restored.try_for_each_label_value_sorted("high", |v, _, _| {
            sorted_50.push(v.to_owned());
            Ok(if sorted_50.len() == 50 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        })?;
        assert_eq!(sorted_50.len(), 50);
        assert!(sorted_50.windows(2).all(|w| w[0] < w[1]));

        // Live append (> 2,800 new values AND updates to existing base values) stays zero-hydration overlay!
        for i in n..n + 2_800 {
            let mut k = Vec::new();
            let high = if i == n + 5 {
                "aaa-live-deadbeef".to_owned()
            } else if i == n + 6 {
                "pfx-deadbeef-002000".to_owned() // existing lazy base slot -> base_deltas!
            } else {
                format!("zzz-live-{i}-end")
            };
            model::encode_key(
                &mut [(model::NAME, "m_one"), ("high", &high), ("zone", "a")],
                &mut k,
            )?;
            let h = fingerprint(&k);
            src.insert(h, &k)?;
            restored.insert(h, &k)?;
        }
        assert!(
            restored.postings[nid_high as usize].as_lazy().is_some(),
            "live writes must NOT hydrate lazy base"
        );
        assert_eq!(restored.key_crc_digest(), src.key_crc_digest());
        assert_eq!(
            restored.metric_series_count("m_one"),
            src.metric_series_count("m_one")
        );
        assert_eq!(
            restored.metric_series_count("m_two"),
            src.metric_series_count("m_two")
        );
        assert!(restored.has_label_value("high", "pfx-deadbeef-002000"));
        assert!(restored.has_label_value("high", "aaa-live-deadbeef"));
        assert!(!restored.has_label_value("high", "nonexistent-val"));
        assert_eq!(restored.tsdb_status(10), src.tsdb_status(10));
        for pat in [".*deadbeef.*", ".*-end", "pfx-deadbeef-002000", "aaa-.*"] {
            let f = [Matcher {
                name: "high".into(),
                op: 2,
                value: pat.into(),
            }
            .compile()?];
            assert_eq!(
                restored.matching(&f, restored.len()),
                src.matching(&f, src.len()),
                "overlay mismatch for {pat}"
            );
        }
        // Re-persisting an overlay-modified lazy label round-trips cleanly!
        let image2 = restored.index_image()?.expect("re-persist overlay image");
        std::fs::write(&idx_path, &image2.bytes)?;
        let restored2 = IndexImage::open(&idx_path)
            .unwrap()
            .restore_catalog(src.key_crc_digest())?;
        let f_sub = [Matcher {
            name: "high".into(),
            op: 2,
            value: ".*deadbeef.*".into(),
        }
        .compile()?];
        assert_eq!(
            restored2.matching(&f_sub, restored2.len()),
            src.matching(&f_sub, src.len())
        );

        let wrong = IndexImage::open(&idx_path).expect("open");
        assert!(wrong.restore_catalog(src.key_crc_digest() ^ 1).is_err());

        let len = image2.bytes.len();
        for pos in [12usize, 20, 48, len / 3, (len * 2) / 3, len - 8] {
            let mut bad = image2.bytes.clone();
            bad[pos] ^= 0x42;
            std::fs::write(&idx_path, &bad)?;
            assert!(IndexImage::open(&idx_path).is_none());
        }
        let _ = std::fs::remove_file(&idx_path);
        Ok(())
    }

    #[test]
    fn q92_uncompressed_presence_disjointness_at_1m_series() -> Result<()> {
        let mut metric_a = RoaringBitmap::new();
        metric_a.insert_range(0..300_000u32);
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
        let hits = loaded_presence
            .iter()
            .filter(|p| !p.is_disjoint(&metric_a))
            .count();
        assert_eq!(hits, 0);
        assert!(start.elapsed().as_millis() < 20);
        Ok(())
    }

    #[test]
    fn snapshot_string_pool_rejects_split_utf8_and_duplicates() -> Result<()> {
        let split_lens = [1u16.to_le_bytes(), 1u16.to_le_bytes()].concat();
        assert!(StringPool::from_snapshot_bytes(&split_lens, &[0xC3u8, 0xA9u8]).is_err());
        let dup_lens = [3u16.to_le_bytes(), 3u16.to_le_bytes()].concat();
        assert!(StringPool::from_snapshot_bytes(&dup_lens, b"foofoo").is_err());
        let ok_raw = "é主机";
        let ok_lens = [2u16.to_le_bytes(), 6u16.to_le_bytes()].concat();
        let pool = StringPool::from_snapshot_bytes(&ok_lens, ok_raw.as_bytes())?;
        assert_eq!(
            (pool.len(), pool.get_str(0), pool.get_str(1)),
            (2, "é", "主机")
        );
        Ok(())
    }

    #[test]
    fn prop_i1_string_pool_bijective_utf8_and_split_boundaries() {
        prop::check(
            "i1_string_pool",
            256,
            |r| r.vec(32, |r| r.utf8_string(24)),
            |v| prop::shrink_vec(v, |s| prop::shrink_string(s)),
            |strings| -> Result<()> {
                let mut pool = StringPool::default();
                let mut map = HashMap::<String, u32>::new();
                for s in strings {
                    let (id, is_new) = pool.intern_bytes(s.as_bytes())?;
                    match map.get(s) {
                        Some(&prev) => ensure!(id == prev && !is_new, "bijectivity broken"),
                        None => {
                            ensure!(is_new && id as usize == map.len(), "id not dense");
                            map.insert(s.clone(), id);
                        }
                    }
                    ensure!(
                        pool.get_str(id) == s.as_str() && pool.get(s) == Some(id),
                        "roundtrip mismatch"
                    );
                }
                let (lens, raw) = pool.serialize_snapshot(pool.len());
                let restored = StringPool::from_snapshot_bytes(&lens, &raw)?;
                ensure!(restored.len() == pool.len(), "snapshot len mismatch");
                for id in 0..pool.len() as u32 {
                    ensure!(
                        restored.get_str(id) == pool.get_str(id),
                        "snapshot str mismatch"
                    );
                }
                // Split multi-byte UTF-8 char across snapshot boundary must always be rejected.
                for s in strings {
                    if let Some((idx, ch)) = s.char_indices().find(|(_, c)| c.len_utf8() > 1) {
                        let b = s.as_bytes();
                        let cut = idx + 1;
                        let bad_lens = [
                            (cut as u16).to_le_bytes(),
                            ((b.len() - cut) as u16).to_le_bytes(),
                        ]
                        .concat();
                        ensure!(
                            StringPool::from_snapshot_bytes(&bad_lens, b).is_err(),
                            "split char {ch:?} accepted"
                        );
                        break;
                    }
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_i2_re2_unbalanced_parens_nested_classes_and_matcher_plan_soundness() {
        // Explicit regression checks for Critical #3 & High unbalanced-paren anchor escapes.
        for bad in [r"a)|(?:b", r")|(", r"foo)bar", r"(unclosed"] {
            assert!(
                Matcher {
                    name: "x".into(),
                    op: 2,
                    value: bad.into()
                }
                .compile()
                .is_err(),
                "unbalanced pattern {bad:?} must fail compile"
            );
            assert!(
                Regex::new(&normalize_re2_pattern(bad)).is_err(),
                "normalized {bad:?} must fail"
            );
        }
        // Critical #3: `r"abc[[a]]xyz"` must agree between `Matcher::compile` and `analyze_regex_plan`.
        let mut cat_crit = Catalog::default();
        for (i, v) in ["abcaxyz", "abca]xyz", "abc[]xyz", "abc[xyz"]
            .iter()
            .enumerate()
        {
            let mut k = Vec::new();
            model::encode_key(
                &mut [(model::NAME, "m"), ("id", &i.to_string()), ("v", v)],
                &mut k,
            )
            .unwrap();
            cat_crit.insert(fingerprint(&k), &k).unwrap();
        }
        let f_crit = Matcher {
            name: "v".into(),
            op: 2,
            value: r"abc[[a]]xyz".into(),
        }
        .compile()
        .unwrap();
        assert!(!f_crit.matches("abcaxyz"));
        assert!(f_crit.matches("abca]xyz"));
        assert!(f_crit.matches("abc[]xyz"));
        assert_eq!(
            cat_crit.matching(std::slice::from_ref(&f_crit), 4),
            vec![1, 2]
        );

        // Build a >TRIGRAM_THRESHOLD catalog once to exercise ALL index paths (trigram, cold SIMD,
        // suffix, prefix, ExactSet, Filtered, Full) across randomized regexes.
        let n = 4_200usize;
        let mut cat = Catalog::with_capacity(n);
        let mut rng = prop::Rng::new(0x12_C0DE);
        let mut batch_keys = Vec::with_capacity(n);
        for i in 0..n {
            let v = match i % 8 {
                0 => format!("api-v{i}-prod"),
                1 => format!("x-deadbeef-{i}-end"),
                2 => format!("abc[{i}]xyz"),
                3 => format!("主机-{i}-éé"),
                4 => format!("foo|bar-{i}"),
                _ => format!("{}-{i}", rng.utf8_string(10)),
            };
            let mut k = Vec::new();
            model::encode_key(
                &mut [(model::NAME, "m"), ("id", &i.to_string()), ("v", &v)],
                &mut k,
            )
            .unwrap();
            batch_keys.push((fingerprint(&k), k));
        }
        let refs: Vec<(u64, &[u8])> = batch_keys.iter().map(|(h, k)| (*h, k.as_slice())).collect();
        let inserted = cat.insert_batch(&refs).unwrap();
        assert_eq!(inserted.len(), n);
        assert_eq!(
            cat.find_batch(&refs)
                .into_iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>(),
            inserted
        );

        prop::check(
            "i2_matcher_plan_soundness",
            256,
            |r| (r.regex_pattern(3), if r.bool() { 2u8 } else { 3u8 }),
            |(pat, op)| {
                prop::shrink_string(pat)
                    .into_iter()
                    .map(|p| (p, *op))
                    .collect()
            },
            |(pat, op)| -> Result<()> {
                let compiled = Matcher {
                    name: "v".into(),
                    op: *op,
                    value: pat.clone(),
                }
                .compile();
                let norm_res = Regex::new(&normalize_re2_pattern(pat));
                ensure!(
                    compiled.is_ok() == norm_res.is_ok(),
                    "compile vs normalize_re2_pattern diverged"
                );
                let Ok(filter) = compiled else {
                    return Ok(());
                };
                let got = cat.matching(std::slice::from_ref(&filter), n);
                let expected: Vec<SeriesId> = (0..n as SeriesId)
                    .filter(|&id| filter.matches(cat.label(id, "v")))
                    .collect();
                ensure!(
                    got == expected,
                    "matcher mismatch for op={op} pat={pat:?} (plan={:?})",
                    analyze_regex_plan(pat)
                );
                Ok(())
            },
        );
    }

    #[test]
    fn prop_i9_zmps0003_rejects_tautology_tampering_and_matches_replay() -> Result<()> {
        // Build a >4096-value catalog so lazy shards + MmapTrigram + CatalogSnapshot are all active.
        let n = 4_300usize;
        let mut src = Catalog::with_capacity(n);
        for i in 0..n {
            let mut k = Vec::new();
            let v = format!("val-{i:05}-suf");
            model::encode_key(
                &mut [
                    (model::NAME, "m"),
                    ("hi", &v),
                    ("lo", if i % 2 == 0 { "a" } else { "b" }),
                ],
                &mut k,
            )?;
            src.insert(fingerprint(&k), &k)?;
        }
        let orig_crc = src.key_crc_digest();
        let img = src.index_image()?.expect("ZMPS0003");
        let base = img.bytes.clone();

        // Helper: recompute header CRC, directory CRC, and every shard/trigram/catalog CRC on a tampered image
        // while keeping `header.prefix_crc` UNCHANGED so only semantic validation (I9) can catch it!
        let re_sign = |buf: &mut [u8]| {
            let label_cnt = u32::from_le_bytes(buf[16..20].try_into().unwrap()) as usize;
            let shard_cnt = u32::from_le_bytes(buf[20..24].try_into().unwrap()) as usize;
            let cat_off = u64::from_le_bytes(buf[24..32].try_into().unwrap()) as usize;
            let cat_len = u32::from_le_bytes(buf[32..36].try_into().unwrap()) as usize;
            let mut p = 40usize;
            for _ in 0..label_cnt {
                let nlen = u16::from_le_bytes(buf[p..p + 2].try_into().unwrap()) as usize;
                p += 2 + nlen + 12;
                let toff = u64::from_le_bytes(buf[p..p + 8].try_into().unwrap()) as usize;
                let tlen = u32::from_le_bytes(buf[p + 8..p + 12].try_into().unwrap()) as usize;
                if tlen > 0 {
                    let tcrc = crc32fast::hash(&buf[toff..toff + tlen]);
                    buf[p + 12..p + 16].copy_from_slice(&tcrc.to_le_bytes());
                }
                let blen = u32::from_le_bytes(buf[p + 16..p + 20].try_into().unwrap()) as usize;
                p += 20 + blen;
            }
            for _ in 0..shard_cnt {
                let soff = u64::from_le_bytes(buf[p + 8..p + 16].try_into().unwrap()) as usize;
                let slen = u32::from_le_bytes(buf[p + 16..p + 20].try_into().unwrap()) as usize;
                let scrc = crc32fast::hash(&buf[soff..soff + slen]);
                buf[p + 20..p + 24].copy_from_slice(&scrc.to_le_bytes());
                p += 24;
            }
            if cat_len > 0 {
                let ccrc = crc32fast::hash(&buf[cat_off..cat_off + cat_len]);
                buf[p..p + 4].copy_from_slice(&ccrc.to_le_bytes());
            }
            p += 4;
            let dcrc = crc32fast::hash(&buf[40..p]);
            buf[p..p + 4].copy_from_slice(&dcrc.to_le_bytes());
            let hcrc = crc32fast::hash(&buf[..36]);
            buf[36..40].copy_from_slice(&hcrc.to_le_bytes());
        };

        let tmp = std::env::temp_dir().join(format!("zm_i9_tamper_{}.idx", std::process::id()));

        // Attack 1a (Header prefix_crc mismatch): flip `header.prefix_crc ^= 1` and re-sign;
        // all names/values/keys/shards/order remain 100% valid, so ONLY `actual_crc == saved_crc` catches it!
        {
            let mut tampered = base.clone();
            let flipped = orig_crc ^ 1;
            tampered[12..16].copy_from_slice(&flipped.to_le_bytes());
            re_sign(&mut tampered);
            std::fs::write(&tmp, &tampered)?;
            let opened = IndexImage::open(&tmp).expect("re-signed CRC passes open()");
            assert!(
                opened.decode_catalog_speculative().is_err(),
                "header prefix_crc mismatch MUST fail actual_crc check"
            );
        }

        // Attack 1b (Silent LZ4 values_raw bit-flip keeping length, sort order, names, postings, & header.prefix_crc):
        // mutate the max value `"val-04299-suf"` -> `"val-04299-sug"`, re-LZ4, splice, and re-sign!
        {
            let mut tampered = base.clone();
            let cat_off = u64::from_le_bytes(tampered[24..32].try_into().unwrap()) as usize;
            let cat_len = u32::from_le_bytes(tampered[32..36].try_into().unwrap()) as usize;
            let cb = &tampered[cat_off..cat_off + cat_len];
            let nl = u32::from_le_bytes(cb[0..4].try_into().unwrap()) as usize;
            let nr = u32::from_le_bytes(cb[4..8].try_into().unwrap()) as usize;
            let mut off = 8 + nl + nr;
            let mut blobs = Vec::with_capacity(4);
            for _ in 0..4 {
                let orig = u32::from_le_bytes(cb[off..off + 4].try_into().unwrap()) as usize;
                let clen = u32::from_le_bytes(cb[off + 4..off + 8].try_into().unwrap()) as usize;
                off += 8;
                blobs.push((orig, cb[off..off + clen].to_vec()));
                off += clen;
            }
            assert_eq!(off, cb.len());
            let mut vr = vec![0u8; blobs[1].0];
            let dec_n = lz4_flex::block::decompress_into(&blobs[1].1, &mut vr)?;
            assert_eq!(dec_n, vr.len());
            let needle = b"val-04299-suf";
            let pos = vr
                .windows(needle.len())
                .position(|w| w == needle)
                .expect("max value in values_raw");
            vr[pos + needle.len() - 1] = b'g'; // same len, strictly largest -> preserves shard order!
            blobs[1].1 = lz4_flex::block::compress(&vr);
            let mut new_cb = cb[..8 + nl + nr].to_vec();
            for (orig, comp) in &blobs {
                new_cb.extend_from_slice(&(*orig as u32).to_le_bytes());
                new_cb.extend_from_slice(&(comp.len() as u32).to_le_bytes());
                new_cb.extend_from_slice(comp);
            }
            tampered.truncate(cat_off);
            tampered.extend_from_slice(&new_cb);
            tampered[32..36].copy_from_slice(&(new_cb.len() as u32).to_le_bytes());
            re_sign(&mut tampered);
            std::fs::write(&tmp, &tampered)?;
            let opened = IndexImage::open(&tmp).expect("re-signed tampered value passes open()");
            assert!(
                opened.decode_catalog_speculative().is_err(),
                "silent LZ4 value bit-flip MUST fail actual_crc check"
            );
            let opened2 = IndexImage::open(&tmp).expect("re-signed open()");
            assert!(
                opened2.restore_catalog(orig_crc).is_err(),
                "restore_catalog(orig_crc) MUST reject silent LZ4 value bit-flip"
            );
        }

        // Attack 2 (Unsorted MmapTrigram directory): swap first two trigram directory entries and re-sign!
        {
            let mut tampered = base.clone();
            let label_cnt = u32::from_le_bytes(tampered[16..20].try_into().unwrap()) as usize;
            let mut p = 40usize;
            let mut tri_off = 0usize;
            for _ in 0..label_cnt {
                let nlen = u16::from_le_bytes(tampered[p..p + 2].try_into().unwrap()) as usize;
                p += 2 + nlen + 12;
                let toff = u64::from_le_bytes(tampered[p..p + 8].try_into().unwrap()) as usize;
                let tlen = u32::from_le_bytes(tampered[p + 8..p + 12].try_into().unwrap()) as usize;
                if tlen > 0 {
                    tri_off = toff;
                }
                let blen =
                    u32::from_le_bytes(tampered[p + 16..p + 20].try_into().unwrap()) as usize;
                p += 20 + blen;
            }
            assert!(tri_off > 0);
            let e0: [u8; 12] = tampered[tri_off + 8..tri_off + 20].try_into().unwrap();
            let e1: [u8; 12] = tampered[tri_off + 20..tri_off + 32].try_into().unwrap();
            tampered[tri_off + 8..tri_off + 20].copy_from_slice(&e1);
            tampered[tri_off + 20..tri_off + 32].copy_from_slice(&e0);
            re_sign(&mut tampered);
            std::fs::write(&tmp, &tampered)?;
            let opened = IndexImage::open(&tmp).expect("re-signed open()");
            assert!(
                opened.decode_catalog_speculative().is_err(),
                "unsorted MmapTrigram MUST fail"
            );
        }

        // Attack 3 (Corrupted lazy shard entry at local > 0): swap singleton SeriesId of local=1 and local=2!
        {
            let mut tampered = base.clone();
            let label_cnt = u32::from_le_bytes(tampered[16..20].try_into().unwrap()) as usize;
            let shard_cnt = u32::from_le_bytes(tampered[20..24].try_into().unwrap()) as usize;
            let mut p = 40usize;
            for _ in 0..label_cnt {
                let nlen = u16::from_le_bytes(tampered[p..p + 2].try_into().unwrap()) as usize;
                p += 2 + nlen + 28;
                let blen = u32::from_le_bytes(tampered[p..p + 4].try_into().unwrap()) as usize;
                p += 4 + blen;
            }
            let mut lazy_shard_off = 0usize;
            let mut lazy_vc = 0usize;
            for _ in 0..shard_cnt {
                let vc = u32::from_le_bytes(tampered[p + 4..p + 8].try_into().unwrap()) as usize;
                let soff = u64::from_le_bytes(tampered[p + 8..p + 16].try_into().unwrap()) as usize;
                if vc > 4_096 {
                    lazy_shard_off = soff;
                    lazy_vc = vc;
                    break;
                }
                p += 24;
            }
            assert!(lazy_vc > 4_096);
            let meta_base = lazy_shard_off + 4 + lazy_vc * 4;
            let m1: [u8; 4] = tampered[meta_base + 4..meta_base + 8].try_into().unwrap();
            let m2: [u8; 4] = tampered[meta_base + 8..meta_base + 12].try_into().unwrap();
            tampered[meta_base + 4..meta_base + 8].copy_from_slice(&m2);
            tampered[meta_base + 8..meta_base + 12].copy_from_slice(&m1);
            re_sign(&mut tampered);
            std::fs::write(&tmp, &tampered)?;
            let opened = IndexImage::open(&tmp).expect("re-signed open()");
            assert!(
                opened.decode_catalog_speculative().is_err(),
                "corrupted lazy shard local>0 MUST fail"
            );
        }

        // Property check: random label sets snapshot -> restore_catalog == full replay!
        prop::check(
            "i9_snapshot_replay_parity",
            64,
            |r| r.vec(48, |r| r.label_set(4)),
            |v| prop::shrink_vec(v, |_| vec![]),
            |series| -> Result<()> {
                let mut cat = Catalog::default();
                for labels in series {
                    if labels.iter().any(|(_, v)| v.is_empty()) {
                        continue;
                    }
                    let mut pairs: Vec<(&str, &str)> = labels
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str()))
                        .collect();
                    let mut raw = Vec::new();
                    if model::encode_key(&mut pairs, &mut raw).is_err() {
                        continue;
                    }
                    let h = fingerprint(&raw);
                    if cat.find(h, &raw).is_none() {
                        cat.insert(h, &raw)?;
                    }
                }
                if cat.is_empty() {
                    return Ok(());
                }
                let crc = cat.key_crc_digest();
                let img = cat.index_image()?.unwrap();
                let (restored, actual_crc) = img.decode_catalog_speculative()?;
                ensure!(
                    actual_crc == crc
                        && restored.key_crc_digest() == crc
                        && restored.len() == cat.len(),
                    "CRC/len mismatch"
                );
                for id in 0..cat.len() as SeriesId {
                    ensure!(restored.key(id) == cat.key(id), "key mismatch at {id}");
                }
                for name in cat.label_names() {
                    let f = Matcher {
                        name: name.into(),
                        op: 1,
                        value: String::new(),
                    }
                    .compile()?;
                    ensure!(
                        restored.matching(std::slice::from_ref(&f), restored.len())
                            == cat.matching(std::slice::from_ref(&f), cat.len()),
                        "query mismatch"
                    );
                }
                Ok(())
            },
        );
        let _ = std::fs::remove_file(&tmp);
        Ok(())
    }

    #[test]
    fn insert_batch_partial_error_still_indexes_registered_prefix() -> Result<()> {
        let mut cat = Catalog::default();
        let (mut k0, mut k1) = (Vec::new(), Vec::new());
        model::encode_key(&mut [(model::NAME, "up"), ("job", "api")], &mut k0)?;
        model::encode_key(&mut [(model::NAME, "up"), ("job", "db")], &mut k1)?;
        let bad_utf8: &[u8] = &[2, 0, 1, 0, b'a', b'b', 0xff]; // invalid UTF-8 value
        let err = cat.insert_batch(&[
            (fingerprint(&k0), k0.as_slice()),
            (fingerprint(&k1), k1.as_slice()),
            (fingerprint(bad_utf8), bad_utf8),
        ]);
        assert!(err.is_err(), "malformed key must fail insert_batch");
        assert_eq!(cat.len(), 2);
        let f_api = Matcher {
            name: "job".into(),
            op: 0,
            value: "api".into(),
        }
        .compile()?;
        let f_db = Matcher {
            name: "job".into(),
            op: 0,
            value: "db".into(),
        }
        .compile()?;
        assert_eq!(cat.matching(std::slice::from_ref(&f_api), 2), vec![0]);
        assert_eq!(cat.matching(std::slice::from_ref(&f_db), 2), vec![1]);
        let img = cat.index_image()?.expect("valid index after partial batch");
        let (restored, crc) = img.decode_catalog_speculative()?;
        assert_eq!(crc, cat.key_crc_digest());
        assert_eq!(restored.matching(std::slice::from_ref(&f_db), 2), vec![1]);
        Ok(())
    }

    #[test]
    #[ignore = "release speedup benchmark for gauntlet-core handoff"]
    fn bench_gauntlet_speedups() -> Result<()> {
        use std::time::Instant;
        let n = 100_000usize;
        let mut keys_raw = Vec::with_capacity(n);
        let mut buf = Vec::new();
        for i in 0..n {
            buf.clear();
            let pod = if i % 1000 == 0 {
                format!("svc-{i:06}-deadbeef-prod")
            } else if i % 500 == 0 {
                format!("svc-{i:06}-prod")
            } else {
                format!("svc-{i:06}-staging")
            };
            model::encode_key(
                &mut [("__name__", "http_requests_total"), ("pod", &pod)],
                &mut buf,
            )?;
            keys_raw.push((fingerprint(&buf), buf.clone()));
        }
        let t0 = Instant::now();
        let mut cat_seq = Catalog::with_capacity(n);
        for (h, k) in &keys_raw {
            cat_seq.insert(*h, k)?;
        }
        let seq_insert_ms = t0.elapsed().as_secs_f64() * 1e3;

        let refs: Vec<(u64, &[u8])> = keys_raw.iter().map(|(h, k)| (*h, k.as_slice())).collect();
        let t1 = Instant::now();
        let mut cat_batch = Catalog::with_capacity(n);
        cat_batch.insert_batch(&refs)?;
        let batch_insert_ms = t1.elapsed().as_secs_f64() * 1e3;

        let t_fb = Instant::now();
        let found = cat_batch.find_batch(&refs);
        let find_batch_ms = t_fb.elapsed().as_secs_f64() * 1e3;
        assert!(found.iter().all(Option::is_some));

        // Linear regex baseline on 100k values
        let re_sfx = Regex::new(&normalize_re2_pattern(".*-prod"))?;
        let re_q72 = Regex::new(&normalize_re2_pattern(".*deadbeef.*"))?;
        let all_vals: Vec<&str> = (0..n as SeriesId)
            .map(|id| cat_seq.label(id, "pod"))
            .collect();
        let t_lin_sfx = Instant::now();
        let lin_sfx: usize = all_vals.iter().filter(|v| re_sfx.is_match(v)).count();
        let lin_sfx_ms = t_lin_sfx.elapsed().as_secs_f64() * 1e3;
        let t_lin_q72 = Instant::now();
        let lin_q72: usize = all_vals.iter().filter(|v| re_q72.is_match(v)).count();
        let lin_q72_ms = t_lin_q72.elapsed().as_secs_f64() * 1e3;

        // MatcherPlan::Suffix & Cold Regex Q72 (cold parallel SIMD vs warm 16-shard trigram)
        let f_sfx = Matcher {
            name: "pod".into(),
            op: 2,
            value: ".*-prod".into(),
        }
        .compile()?;
        let f_q72 = Matcher {
            name: "pod".into(),
            op: 2,
            value: ".*deadbeef.*".into(),
        }
        .compile()?;
        let t_q72_cold = Instant::now();
        let q72_cold = cat_seq.matching(std::slice::from_ref(&f_q72), cat_seq.len());
        let q72_cold_ms = t_q72_cold.elapsed().as_secs_f64() * 1e3;
        let t_q72_build = Instant::now();
        let q72_warm1 = cat_seq.matching(std::slice::from_ref(&f_q72), cat_seq.len());
        let q72_build_ms = t_q72_build.elapsed().as_secs_f64() * 1e3;
        let t_q72_warm = Instant::now();
        let q72_warm = cat_seq.matching(std::slice::from_ref(&f_q72), cat_seq.len());
        let q72_warm_ms = t_q72_warm.elapsed().as_secs_f64() * 1e3;
        let t_sfx_warm = Instant::now();
        let sfx_warm = cat_seq.matching(std::slice::from_ref(&f_sfx), cat_seq.len());
        let sfx_warm_ms = t_sfx_warm.elapsed().as_secs_f64() * 1e3;
        assert_eq!(q72_cold.len(), lin_q72);
        assert_eq!(q72_warm1.len(), lin_q72);
        assert_eq!(q72_warm.len(), lin_q72);
        assert_eq!(sfx_warm.len(), lin_sfx);

        // Post-restart lazy-mmap zero-hydration first write + tail > 2048 incremental trigram
        let img = cat_seq.index_image()?.unwrap();
        let (mut restored, _) = img.decode_catalog_speculative()?;
        buf.clear();
        model::encode_key(
            &mut [
                ("__name__", "http_requests_total"),
                ("pod", "post-restart-deadbeef-prod"),
            ],
            &mut buf,
        )?;
        let h_new = fingerprint(&buf);
        let t_first_wr = Instant::now();
        restored.insert(h_new, &buf)?;
        let first_write_us = t_first_wr.elapsed().as_secs_f64() * 1e6;
        for i in 0..3_000usize {
            buf.clear();
            let pod = if i == 2500 {
                "tail-2500-deadbeef-prod".to_owned()
            } else {
                format!("tail-{i:06}-staging")
            };
            model::encode_key(
                &mut [("__name__", "http_requests_total"), ("pod", &pod)],
                &mut buf,
            )?;
            restored.insert(fingerprint(&buf), &buf)?;
        }
        let t_tail_q = Instant::now();
        let tail_hits = restored.matching(std::slice::from_ref(&f_q72), restored.len());
        let tail_q_ms = t_tail_q.elapsed().as_secs_f64() * 1e3;
        let t_tail_q2 = Instant::now();
        let tail_hits2 = restored.matching(std::slice::from_ref(&f_q72), restored.len());
        let tail_q2_ms = t_tail_q2.elapsed().as_secs_f64() * 1e3;
        assert_eq!(tail_hits.len(), lin_q72 + 2);
        assert_eq!(tail_hits2.len(), lin_q72 + 2);

        println!(
            "SPEEDUP_BENCH n={n}:\n  \
             insert_seq={seq_insert_ms:.2}ms | insert_batch={batch_insert_ms:.2}ms | find_batch={find_batch_ms:.2}ms\n  \
             linear_suffix={lin_sfx_ms:.3}ms | indexed_suffix={sfx_warm_ms:.3}ms ({:.1}x)\n  \
             linear_q72={lin_q72_ms:.3}ms | cold_q72_par_simd={q72_cold_ms:.3}ms ({:.1}x) | trigram_build+q={q72_build_ms:.2}ms | warm_q72_trigram={q72_warm_ms:.3}ms ({:.1}x)\n  \
             post_restart_first_write={first_write_us:.1}us | post_restart_tail3000_q1={tail_q_ms:.3}ms | post_restart_tail3000_q2={tail_q2_ms:.3}ms",
            lin_sfx_ms / sfx_warm_ms.max(1e-6),
            lin_q72_ms / q72_cold_ms.max(1e-6),
            lin_q72_ms / q72_warm_ms.max(1e-6),
        );
        Ok(())
    }

    #[test]
    fn catalog_parallel_regex_parity() -> Result<()> {
        let mut cat = Catalog::with_capacity(12_000);
        let mut key_buf = Vec::new();
        let n = 10_000usize;
        for i in 0..n {
            key_buf.clear();
            let pod = if i % 5 == 0 {
                format!("checkout-{i:08x}-pod")
            } else if i % 7 == 0 {
                format!("api-{i:06}-canary-0")
            } else if i % 11 == 0 {
                // Multi-series posting (shared pod value across multiple series)
                format!("shared-pod-{}", i % 37)
            } else {
                format!("worker-{i:06}-prod")
            };
            let svc = format!("svc-{:02}", i % 20);
            let seq = format!("s{i}");
            model::encode_key(
                &mut [
                    (model::NAME, "http_requests_total"),
                    ("pod", &pod),
                    ("seq", &seq),
                    ("service", &svc),
                ],
                &mut key_buf,
            )?;
            cat.insert(fingerprint(&key_buf), &key_buf)?;
        }
        // Also test ZMPS0003 mmap-restored catalog + live tail overlay!
        let img = cat.index_image()?.expect("index image");
        let (mut restored, _) = img.decode_catalog_speculative()?;
        for i in n..n + 256 {
            key_buf.clear();
            let pod = format!("checkout-{i:08x}-pod");
            model::encode_key(
                &mut [
                    (model::NAME, "http_requests_total"),
                    ("pod", &pod),
                    ("service", "svc-00"),
                ],
                &mut key_buf,
            )?;
            restored.insert(fingerprint(&key_buf), &key_buf)?;
        }

        let cases: &[&[(u8, &str, &str)]] = &[
            &[(2, "pod", "checkout-[a-f0-9]{8}-.*")],
            &[(3, "pod", ".*-canary-.*")],
            &[(2, "pod", ".*-(pod|0)")],
            &[(2, "pod", "shared-pod-[0-9]+")],
            &[(2, "pod", ".*"), (3, "pod", ".*-canary-.*")],
            &[
                (0, "service", "svc-00"),
                (2, "pod", "checkout-[a-f0-9]{8}-.*"),
            ],
            &[(2, "pod", "(checkout|worker)-.*-p.*")],
            &[(3, "pod", "checkout-.*|worker-.*")],
        ];
        for target_cat in [&cat, &restored] {
            for &spec in cases {
                let filters: Vec<Filter> = spec
                    .iter()
                    .map(|&(op, name, val)| {
                        Matcher {
                            name: name.into(),
                            op,
                            value: val.into(),
                        }
                        .compile()
                    })
                    .collect::<Result<_>>()?;
                let got = target_cat.matching(&filters, target_cat.len());
                let expected: Vec<SeriesId> = (0..target_cat.len() as SeriesId)
                    .filter(|&id| {
                        let k = target_cat.key(id);
                        filters.iter().all(|f| {
                            let val = model::label(&k, &f.matcher.name);
                            f.matches(val)
                        })
                    })
                    .collect();
                assert_eq!(got, expected, "parallel regex mismatch for spec={spec:?}");
            }
            // Verify try_for_each_label_value_sorted_from resume matches full sorted scan.
            let mut full = Vec::new();
            let _ = target_cat.try_for_each_label_value_sorted("pod", |v, _, _| {
                full.push(v.to_owned());
                Ok(ControlFlow::<()>::Continue(()))
            })?;
            let mut chunked = Vec::new();
            let mut after: Option<String> = None;
            loop {
                let mut batch = Vec::new();
                let _ = target_cat.try_for_each_label_value_sorted_from(
                    "pod",
                    after.as_deref().map(str::as_bytes),
                    |v, _, _| {
                        batch.push(v.to_owned());
                        if batch.len() >= 137 {
                            return Ok(ControlFlow::Break(()));
                        }
                        Ok(ControlFlow::Continue(()))
                    },
                )?;
                if batch.is_empty() {
                    break;
                }
                after = batch.last().cloned();
                chunked.extend(batch);
            }
            assert_eq!(chunked, full);
        }
        Ok(())
    }
}
