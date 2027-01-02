//! Uniform SoA `SeriesBatch` intermediate representation, `RowAcc`, `KeyInterner`, and key projection.
use super::EvalError;
use crate::{
    aggregators::warn_quantile_param,
    options::SAMPLE_LIMIT,
    value::{
        Annotations, BatchValues, CatalogView, ExtractedLabels, HPoint, HistOverlay, KeyArena,
        ScalarSource, Series, SeriesKey, StepGrid, canonical_drop_name, canonical_from_labels,
        canonical_project, push_canonical_entry,
    },
};
use hashbrown::{HashMap, HashTable};
use rayon::prelude::*;
use std::hash::BuildHasher;

pub(super) struct KeyInterner {
    pub arena: KeyArena,
    table: HashTable<usize>,
    hasher: foldhash::fast::RandomState,
}
impl KeyInterner {
    pub(super) fn with_capacity(keys: usize, bytes: usize) -> Self {
        Self {
            arena: KeyArena::with_capacity(keys, bytes),
            table: HashTable::with_capacity(keys),
            hasher: Default::default(),
        }
    }
    #[inline]
    pub(super) fn intern(&mut self, kb: &[u8]) -> (usize, bool) {
        let h = self.hasher.hash_one(kb);
        if let Some(&idx) = self.table.find(h, |&i| self.arena.get(i as u32) == kb) {
            return (idx, false);
        }
        let idx = self.arena.push(kb) as usize;
        let (a, hs) = (&self.arena, &self.hasher);
        self.table
            .insert_unique(h, idx, |&i| hs.hash_one(a.get(i as u32)));
        (idx, true)
    }
    #[inline]
    pub(super) fn get_or_insert(&mut self, kb: &[u8]) -> usize {
        self.intern(kb).0
    }
    #[inline]
    pub(super) fn find(&self, kb: &[u8]) -> Option<usize> {
        let h = self.hasher.hash_one(kb);
        self.table
            .find(h, |&i| self.arena.get(i as u32) == kb)
            .copied()
    }
    #[inline]
    pub(super) fn retained_bytes(&self) -> usize {
        self.arena.byte_len() + self.arena.len() * (size_of::<usize>() + 16)
    }
}

pub(super) struct RowAcc {
    pub keys: Vec<SeriesKey>,
    pub rows: Vec<Vec<(u32, f64)>>,
    pub hists: HistOverlay,
}
impl RowAcc {
    pub(super) fn with_cap(n: usize) -> Self {
        Self {
            keys: Vec::with_capacity(n),
            rows: Vec::with_capacity(n),
            hists: Vec::new(),
        }
    }
    pub(super) fn push(&mut self, k: SeriesKey, fr: Vec<(u32, f64)>, hr: Vec<(u32, HPoint)>) {
        if !fr.is_empty() || !hr.is_empty() {
            let osi = self.keys.len();
            self.keys.push(k);
            self.rows.push(fr);
            if !hr.is_empty() {
                self.hists.push((osi, hr));
            }
        }
    }
    pub(super) fn push_f(&mut self, k: SeriesKey, fr: Vec<(u32, f64)>) {
        if !fr.is_empty() {
            self.keys.push(k);
            self.rows.push(fr);
        }
    }
    pub(super) fn finish(self, grid: StepGrid, arena: KeyArena, unique: bool) -> SeriesBatch {
        SeriesBatch::from_rows(grid, self.keys, arena, &self.rows, self.hists, unique)
    }
}

#[inline]
pub(super) fn hist_map_of(hists: &Option<HistOverlay>) -> HashMap<usize, usize> {
    hists
        .as_ref()
        .map(|ov| {
            ov.iter()
                .enumerate()
                .map(|(hi, (si, _))| (*si, hi))
                .collect()
        })
        .unwrap_or_default()
}

#[inline]
pub(super) fn hist_overlay_samples(hists: &Option<HistOverlay>) -> usize {
    hists.as_ref().map_or(0, |ov| {
        ov.iter()
            .flat_map(|(_, p)| p)
            .map(|(_, hp)| hp.hist.sample_size())
            .sum()
    })
}

#[inline]
pub(super) fn warn_quantile_source(q: ScalarSource<'_>, pos: usize, annos: &mut Annotations) {
    match q {
        ScalarSource::Const(v) => warn_quantile_param(v, pos, annos),
        ScalarSource::Steps(vs) => vs.iter().for_each(|&v| warn_quantile_param(v, pos, annos)),
    }
}

#[inline]
pub(super) fn check_sample_limit(peak: usize) -> Result<(), EvalError> {
    if peak > SAMPLE_LIMIT {
        return Err(EvalError::Execution(format!(
            "query processing would load too many samples into memory (limit: {SAMPLE_LIMIT})"
        )));
    }
    Ok(())
}

pub(super) enum BatchPacker {
    Dense {
        vals: Vec<f64>,
        present: Vec<u64>,
        steps: usize,
        all_p: bool,
        safe: bool,
    },
    Sparse {
        offsets: Vec<u32>,
        step_idx: Vec<u32>,
        vals: Vec<f64>,
        safe: bool,
    },
}
impl BatchPacker {
    pub(super) fn new(steps: usize, n: usize, total_pts: usize, allow_dense: bool) -> Self {
        let slots = n.saturating_mul(steps);
        let dense = allow_dense
            && ((steps == 1 && total_pts == n)
                || (slots <= 1_000_000 && total_pts.saturating_mul(3) >= slots.saturating_mul(2)));
        if dense {
            let all_p = total_pts == slots;
            Self::Dense {
                vals: vec![0.0; slots],
                present: if all_p {
                    Vec::new()
                } else {
                    vec![0u64; slots.div_ceil(64)]
                },
                steps,
                all_p,
                safe: true,
            }
        } else {
            let mut offsets = Vec::with_capacity(n + 1);
            offsets.push(0u32);
            Self::Sparse {
                offsets,
                step_idx: Vec::with_capacity(total_pts),
                vals: Vec::with_capacity(total_pts),
                safe: true,
            }
        }
    }
    #[inline]
    pub(super) fn put(&mut self, si: usize, s: u32, v: f64) {
        let ok = v.is_finite() && v.abs() < 1e290;
        match self {
            Self::Dense {
                vals,
                present,
                steps,
                all_p,
                safe,
            } => {
                let idx = si * *steps + s as usize;
                vals[idx] = v;
                if !*all_p {
                    present[idx >> 6] |= 1u64 << (idx & 63);
                }
                *safe &= ok;
            }
            Self::Sparse {
                step_idx,
                vals,
                safe,
                ..
            } => {
                step_idx.push(s);
                vals.push(v);
                *safe &= ok;
            }
        }
    }
    #[inline]
    pub(super) fn end_row(&mut self) {
        if let Self::Sparse {
            offsets, step_idx, ..
        } = self
        {
            offsets.push(step_idx.len() as u32);
        }
    }
    pub(super) fn finish(self) -> (BatchValues, bool) {
        match self {
            Self::Dense {
                vals,
                present,
                steps,
                safe,
                ..
            } => (
                BatchValues::Dense {
                    vals,
                    present,
                    steps,
                },
                safe,
            ),
            Self::Sparse {
                offsets,
                step_idx,
                vals,
                safe,
            } => (
                BatchValues::Sparse {
                    offsets,
                    step_idx,
                    vals,
                },
                safe,
            ),
        }
    }
}

pub fn pack_step_rows_auto(steps: usize, rows: &[Vec<(u32, f64)>]) -> (BatchValues, bool) {
    if rows.is_empty() {
        return (BatchValues::empty_dense(steps), true);
    }
    let total_pts: usize = rows.iter().map(Vec::len).sum();
    let mut p = BatchPacker::new(steps, rows.len(), total_pts, true);
    for (si, r) in rows.iter().enumerate() {
        r.iter().for_each(|&(s, v)| p.put(si, s, v));
        p.end_row();
    }
    p.finish()
}

#[derive(Clone, Debug)]
pub(crate) struct SeriesBatch {
    pub grid: StepGrid,
    pub keys: Vec<SeriesKey>,
    pub arena: KeyArena,
    pub values: BatchValues,
    pub histograms: Option<HistOverlay>,
    pub keys_guaranteed_unique: bool,
    pub all_safe_finite: bool,
}

#[derive(Clone, Debug)]
pub(super) enum EvalBatchOut {
    Batch(SeriesBatch),
    ConstScalar(f64),
    StepScalar(Vec<f64>),
}
impl EvalBatchOut {
    #[inline]
    pub(super) fn sample_count(&self) -> usize {
        match self {
            Self::Batch(b) => b.sample_count(),
            _ => 0,
        }
    }
    #[inline]
    pub(super) fn as_scalar_source(&self) -> Option<ScalarSource<'_>> {
        match self {
            Self::ConstScalar(v) => Some(ScalarSource::Const(*v)),
            Self::StepScalar(vs) => Some(ScalarSource::Steps(vs)),
            Self::Batch(_) => None,
        }
    }
}

pub(super) fn resolve_storage_keys_batched(
    entries: &[(usize, u32, bool)],
    catalog: Option<&dyn CatalogView>,
    out: &mut KeyArena,
    map_idx: &mut [u32],
) {
    let Some(cat) = catalog else { return };
    for drop_name in [false, true] {
        let mut pos = Vec::new();
        let mut ids = Vec::new();
        for &(slot, id, dn) in entries {
            if dn == drop_name {
                pos.push(slot);
                ids.push(id);
            }
        }
        if !ids.is_empty() {
            if ids.len() >= 4_096 {
                let chunk_sz =
                    (ids.len() / rayon::current_num_threads().max(1)).clamp(1_024, 8_192);
                let arenas: Vec<KeyArena> = ids
                    .par_chunks(chunk_sz)
                    .map(|ch| {
                        let mut local = KeyArena::with_capacity(ch.len(), ch.len() * 64);
                        cat.materialize_keys(ch, drop_name, &mut local);
                        local
                    })
                    .collect();
                let base = out.len() as u32;
                for local in &arenas {
                    out.append_arena(local);
                }
                pos.into_iter()
                    .enumerate()
                    .for_each(|(i, slot)| map_idx[slot] = base + i as u32);
            } else {
                let base = out.len() as u32;
                cat.materialize_keys(&ids, drop_name, out);
                pos.into_iter()
                    .enumerate()
                    .for_each(|(i, slot)| map_idx[slot] = base + i as u32);
            }
        }
    }
}

pub(super) fn sorted_by_cols(grouping: &[String], without: bool, drop_name: bool) -> Vec<&str> {
    if without {
        return Vec::new();
    }
    let mut v: Vec<&str> = grouping.iter().map(String::as_str).collect();
    v.sort_unstable();
    v.dedup();
    if drop_name {
        v.retain(|&n| !matches!(n, "__name__" | "__type__" | "__unit__"));
    }
    v
}

pub(super) fn group_storage_ids(
    active_ids: &[u32],
    grouping: &[String],
    sorted_by: &[&str],
    without: bool,
    catalog: &dyn CatalogView,
) -> Result<(KeyArena, Vec<u32>), EvalError> {
    let n = active_ids.len();
    if n == 0 {
        return Ok((KeyArena::default(), Vec::new()));
    }
    if !without && sorted_by.is_empty() {
        let mut a = KeyArena::with_capacity(1, 0);
        a.push(&[]);
        return Ok((a, vec![0u32; n]));
    }
    if !without {
        let mut ext = ExtractedLabels::default();
        catalog.extract_labels_batch(active_ids, sorted_by, &mut ext);
        let hasher = foldhash::fast::RandomState::default();
        let mut arena = KeyArena::with_capacity(32, 512);
        let mut sg = Vec::with_capacity(n);
        let mut buf = Vec::with_capacity(64);
        let mut tbl = HashTable::<(u32, u32)>::with_capacity(64);
        for row in 0..n {
            let tuple = ext.row_slice(row);
            let h = hasher.hash_one(tuple);
            let gid = if let Some(&(_, g)) =
                tbl.find(h, |&(r, _)| ext.row_slice(r as usize) == tuple)
            {
                g
            } else {
                buf.clear();
                for (col, &name) in sorted_by.iter().enumerate() {
                    if tuple[col] != 0 {
                        push_canonical_entry(&mut buf, name.as_bytes(), ext.val_bytes(tuple[col]));
                    }
                }
                let g = arena.push(&buf);
                tbl.insert_unique(h, (row as u32, g), |&(r, _)| {
                    hasher.hash_one(ext.row_slice(r as usize))
                });
                g
            };
            sg.push(gid);
        }
        return Ok((arena, sg));
    }
    let mut raw = KeyArena::with_capacity(n, n.saturating_mul(48));
    catalog
        .project_batch(active_ids, grouping, true, false, true, &mut raw)
        .map_err(|e| EvalError::Execution(e.to_string()))?;
    let mut gm = KeyInterner::with_capacity(32, 1024);
    let sg = (0..n)
        .map(|r| gm.get_or_insert(raw.get(r as u32)) as u32)
        .collect();
    Ok((gm.arena, sg))
}

impl SeriesBatch {
    pub(crate) fn empty(grid: StepGrid) -> Self {
        Self {
            grid,
            keys: Vec::new(),
            arena: KeyArena::default(),
            values: BatchValues::empty_dense(grid.count),
            histograms: None,
            keys_guaranteed_unique: true,
            all_safe_finite: true,
        }
    }
    pub(super) fn from_rows(
        grid: StepGrid,
        keys: Vec<SeriesKey>,
        arena: KeyArena,
        rows: &[Vec<(u32, f64)>],
        hists: HistOverlay,
        unique: bool,
    ) -> Self {
        let (values, all_safe_finite) = pack_step_rows_auto(grid.count, rows);
        Self {
            grid,
            keys,
            arena,
            values,
            histograms: (!hists.is_empty()).then_some(hists),
            keys_guaranteed_unique: unique,
            all_safe_finite,
        }
    }
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    #[inline]
    pub(crate) fn is_pure_float(&self) -> bool {
        self.histograms.as_ref().is_none_or(Vec::is_empty)
    }
    pub(crate) fn sample_count(&self) -> usize {
        self.values
            .total_points()
            .saturating_add(hist_overlay_samples(&self.histograms))
    }

    pub(super) fn project_keys(
        &self,
        grouping: &[String],
        without: bool,
        catalog: Option<&dyn CatalogView>,
    ) -> Result<(KeyInterner, Vec<usize>), EvalError> {
        let mut gm = KeyInterner::with_capacity(32, 1024);
        let mut sg = vec![0usize; self.len()];
        if self.is_empty() {
            return Ok((gm, sg));
        }
        if !without && grouping.is_empty() {
            sg.fill(gm.get_or_insert(&[]));
            return Ok((gm, sg));
        }
        let mut derived = Vec::new();
        let mut kp = Vec::new();
        let mut ki = Vec::new();
        let mut dp = Vec::new();
        let mut di = Vec::new();
        for (si, &sk) in self.keys.iter().enumerate() {
            match sk {
                SeriesKey::Derived(idx) => derived.push((si, idx)),
                SeriesKey::Storage { id, drop_name } => {
                    let (p, i) = if drop_name {
                        (&mut dp, &mut di)
                    } else {
                        (&mut kp, &mut ki)
                    };
                    p.push(si);
                    i.push(id);
                }
            }
        }
        if derived.len() >= 2_048 {
            let chunk_sz = (derived.len() / rayon::current_num_threads().max(1)).clamp(512, 4_096);
            let parts: Vec<(KeyArena, Vec<u32>)> = derived
                .par_chunks(chunk_sz)
                .map(|ch| {
                    let mut lm = KeyInterner::with_capacity(64, 2048);
                    let mut lsg = Vec::with_capacity(ch.len());
                    let mut buf = Vec::with_capacity(128);
                    for &(_, idx) in ch {
                        buf.clear();
                        canonical_project(
                            self.arena.get(idx),
                            grouping,
                            without,
                            without,
                            &mut buf,
                        );
                        lsg.push(lm.get_or_insert(&buf) as u32);
                    }
                    (lm.arena, lsg)
                })
                .collect();
            for (ch, (la, lsg)) in derived.chunks(chunk_sz).zip(parts) {
                let l2g: Vec<_> = (0..la.len())
                    .map(|g| gm.get_or_insert(la.get(g as u32)))
                    .collect();
                ch.iter()
                    .zip(&lsg)
                    .for_each(|(&(si, _), &lg)| sg[si] = l2g[lg as usize]);
            }
        } else if !derived.is_empty() {
            let mut buf = Vec::with_capacity(128);
            for &(si, idx) in &derived {
                buf.clear();
                canonical_project(self.arena.get(idx), grouping, without, without, &mut buf);
                sg[si] = gm.get_or_insert(&buf);
            }
        }
        if let Some(cat) = catalog {
            for (ids, positions, dn) in [(&ki, &kp, false), (&di, &dp, true)] {
                if ids.is_empty() {
                    continue;
                }
                let by_cols = sorted_by_cols(grouping, without, dn);
                if ids.len() >= 4_096 {
                    let chunk_sz =
                        (ids.len() / rayon::current_num_threads().max(1)).clamp(1_024, 8_192);
                    let parts: Vec<(KeyArena, Vec<u32>)> = ids
                        .par_chunks(chunk_sz)
                        .map(|ch| group_storage_ids(ch, grouping, &by_cols, without, cat))
                        .collect::<Result<_, _>>()?;
                    for (pos_ch, (la, lsg)) in positions.chunks(chunk_sz).zip(parts) {
                        let l2g: Vec<_> = (0..la.len())
                            .map(|g| gm.get_or_insert(la.get(g as u32)))
                            .collect();
                        pos_ch
                            .iter()
                            .zip(&lsg)
                            .for_each(|(&si, &lg)| sg[si] = l2g[lg as usize]);
                    }
                } else {
                    let (la, lsg) = group_storage_ids(ids, grouping, &by_cols, without, cat)?;
                    let l2g: Vec<_> = (0..la.len())
                        .map(|g| gm.get_or_insert(la.get(g as u32)))
                        .collect();
                    positions
                        .iter()
                        .zip(&lsg)
                        .for_each(|(&si, &lg)| sg[si] = l2g[lg as usize]);
                }
            }
        }
        Ok((gm, sg))
    }

    pub(super) fn drop_histograms(&mut self) {
        if self.histograms.take().is_none()
            || (0..self.len()).all(|si| self.values.series_has_any(si))
        {
            return;
        }
        let mut acc = RowAcc::with_cap(self.len());
        for si in 0..self.len() {
            let mut r = Vec::new();
            self.values.for_each_present(si, |s, v| r.push((s, v)));
            acc.push_f(self.keys[si], r);
        }
        (self.values, self.all_safe_finite) = pack_step_rows_auto(self.grid.count, &acc.rows);
        self.keys = acc.keys;
    }

    #[inline]
    pub(crate) fn key_bytes<'a>(
        &'a self,
        si: usize,
        catalog: Option<&dyn CatalogView>,
        scratch: &'a mut Vec<u8>,
    ) -> &'a [u8] {
        match self.keys[si] {
            SeriesKey::Derived(idx) => self.arena.get(idx),
            SeriesKey::Storage { id, drop_name } => {
                scratch.clear();
                if let Some(cat) = catalog {
                    cat.canonical_key(id, drop_name, scratch);
                }
                scratch.as_slice()
            }
        }
    }

    pub(super) fn drop_names_in_place(&mut self) {
        let mut had_derived = false;
        let mut had_flip = false;
        for k in &mut self.keys {
            match k {
                SeriesKey::Storage { drop_name, .. } if !*drop_name => {
                    *drop_name = true;
                    had_flip = true;
                }
                SeriesKey::Derived(_) => had_derived = true,
                _ => {}
            }
        }
        if had_derived {
            let mut na = KeyArena::with_capacity(self.arena.len(), self.arena.byte_len());
            let mut tmp = Vec::with_capacity(128);
            for k in &mut self.keys {
                if let SeriesKey::Derived(idx) = k {
                    tmp.clear();
                    canonical_drop_name(self.arena.get(*idx), &mut tmp);
                    *idx = na.push(&tmp);
                }
            }
            self.arena = na;
        }
        if had_derived || had_flip {
            self.keys_guaranteed_unique = false;
        }
    }

    pub(crate) fn resolve_all_canonical_keys(
        &self,
        catalog: Option<&dyn CatalogView>,
    ) -> (KeyArena, Vec<u32>) {
        let n = self.len();
        let mut out = KeyArena::with_capacity(n, n * 64);
        let mut map = vec![0u32; n];
        let mut st = Vec::new();
        for (si, &k) in self.keys.iter().enumerate() {
            match k {
                SeriesKey::Derived(idx) => map[si] = out.push(self.arena.get(idx)),
                SeriesKey::Storage { id, drop_name } => st.push((si, id, drop_name)),
            }
        }
        resolve_storage_keys_batched(&st, catalog, &mut out, &mut map);
        (out, map)
    }

    pub(super) fn merge_same_key(
        &mut self,
        catalog: Option<&dyn CatalogView>,
    ) -> Result<(), EvalError> {
        if self.keys_guaranteed_unique || self.len() <= 1 {
            self.keys_guaranteed_unique = true;
            return Ok(());
        }
        let n = self.len();
        let all_derived = self.keys.iter().all(|k| matches!(k, SeriesKey::Derived(_)));
        let owned_resolved;
        let (resolved, key_map): (&KeyArena, Vec<u32>) = if all_derived {
            let map = self
                .keys
                .iter()
                .map(|k| match *k {
                    SeriesKey::Derived(idx) => idx,
                    SeriesKey::Storage { .. } => unreachable!(),
                })
                .collect();
            (&self.arena, map)
        } else {
            let (r, m) = self.resolve_all_canonical_keys(catalog);
            owned_resolved = r;
            (&owned_resolved, m)
        };
        let hasher = foldhash::fast::RandomState::default();
        let hashes: Vec<u64> = if n >= 2_048 {
            key_map
                .par_iter()
                .map(|&kidx| hasher.hash_one(resolved.get(kidx)))
                .collect()
        } else {
            key_map
                .iter()
                .map(|&kidx| hasher.hash_one(resolved.get(kidx)))
                .collect()
        };
        let mut tbl = HashTable::<usize>::with_capacity(n);
        let mut has_dup = false;
        for si in 0..n {
            let h = hashes[si];
            let kb = resolved.get(key_map[si]);
            if tbl.find(h, |&p| resolved.get(key_map[p]) == kb).is_some() {
                has_dup = true;
                break;
            }
            tbl.insert_unique(h, si, |&p| hashes[p]);
        }
        if !has_dup {
            self.keys_guaranteed_unique = true;
            return Ok(());
        }
        drop(tbl);
        let mut int = KeyInterner::with_capacity(n, resolved.byte_len());
        let mut groups = Vec::<Vec<usize>>::with_capacity(n);
        for (si, &kidx) in key_map.iter().enumerate().take(n) {
            let (gi, is_new) = int.intern(resolved.get(kidx));
            if is_new {
                groups.push(vec![si]);
            } else {
                groups[gi].push(si);
            }
        }
        let hm = hist_map_of(&self.histograms);
        let mut packer = BatchPacker::new(
            self.grid.count,
            groups.len(),
            self.values.total_points(),
            false,
        );
        let mut new_hists = Vec::new();
        let mut mf = Vec::<(u32, f64)>::new();
        let mut mh = Vec::<(u32, HPoint)>::new();
        let dup_err =
            || EvalError::Execution("vector cannot contain metrics with the same labelset".into());
        for (out_si, members) in groups.into_iter().enumerate() {
            mf.clear();
            mh.clear();
            for &si in &members {
                self.values.for_each_present(si, |s, v| mf.push((s, v)));
                if let Some(&hi) = hm.get(&si)
                    && let Some(ov) = &self.histograms
                {
                    mh.extend(ov[hi].1.iter().cloned());
                }
            }
            if members.len() > 1 {
                mf.sort_unstable_by_key(|&(s, _)| s);
                mh.sort_unstable_by_key(|(s, _)| *s);
                if mf.windows(2).any(|w| w[0].0 == w[1].0)
                    || mh.windows(2).any(|w| w[0].0 == w[1].0)
                {
                    return Err(dup_err());
                }
                let (mut fi, mut hi) = (0, 0);
                while fi < mf.len() && hi < mh.len() {
                    match mf[fi].0.cmp(&mh[hi].0) {
                        std::cmp::Ordering::Equal => return Err(dup_err()),
                        std::cmp::Ordering::Less => fi += 1,
                        std::cmp::Ordering::Greater => hi += 1,
                    }
                }
            }
            mf.iter().for_each(|&(s, v)| packer.put(0, s, v));
            packer.end_row();
            if !mh.is_empty() {
                new_hists.push((out_si, std::mem::take(&mut mh)));
            }
        }
        self.keys = (0..int.arena.len())
            .map(|i| SeriesKey::Derived(i as u32))
            .collect();
        self.arena = int.arena;
        (self.values, _) = packer.finish();
        self.histograms = (!new_hists.is_empty()).then_some(new_hists);
        self.keys_guaranteed_unique = true;
        Ok(())
    }

    pub(super) fn from_series_vec(grid: StepGrid, series: Vec<Series>) -> Self {
        if series.is_empty() {
            return Self::empty(grid);
        }
        let n = series.len();
        let mut arena = KeyArena::with_capacity(n, n * 64);
        let mut acc = RowAcc::with_cap(n);
        let mut kb = Vec::with_capacity(128);
        let step_of = |ts: i64| {
            if grid.step_ms > 0 {
                ((i128::from(ts) - i128::from(grid.start_ms)) / i128::from(grid.step_ms)) as u32
            } else {
                0
            }
        };
        for s in series {
            kb.clear();
            canonical_from_labels(&s.metric, &mut kb);
            let k = SeriesKey::Derived(arena.push(&kb));
            let fr = s
                .floats
                .into_iter()
                .map(|fp| (step_of(fp.ts), fp.val))
                .collect();
            let hr = s
                .histograms
                .into_iter()
                .map(|hp| (step_of(hp.ts), hp))
                .collect();
            acc.push(k, fr, hr);
        }
        acc.finish(grid, arena, false)
    }
}
