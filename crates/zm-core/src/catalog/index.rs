//! Sharded `mmap`-backed v0.7.0 inverted index & catalog snapshot (`ZMPS0003`) with full
//! `I9` verification (computed key CRC, canonicality, exhaustive shard/posting check, `u32` guards).
use super::arena::StringPool;
use super::keys::Keys;
use super::trigram::{MmapTrigram, TRIGRAM_THRESHOLD, TrigramIndex};
use super::values::{LabelIndex, LazyMmapLabel};
use super::{Catalog, ID_SHARDS, NameId, Postings, SMALL_IDS, ValueId, id_shard_index};
use crate::model::{MAX_SERIES, SeriesId};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::sync::{Arc, atomic::Ordering::Relaxed};
use std::{io::Read, ops::ControlFlow, path::Path};

const MAGIC: &[u8; 8] = b"ZMPS0003";
const HEADER_LEN: usize = 40;
const SHARD_VALUES: usize = 16_384;
const SHARD_DIR_LEN: usize = 24;
const MAX_SNAP_BLOB: usize = 512 << 20;
const NON_SINGLE: u32 = 0x8000_0000;

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}
fn map_par<T: Sync, R: Send>(
    xs: &[T],
    par: bool,
    f: impl Fn(&T) -> Result<R> + Sync + Send,
) -> Result<Vec<R>> {
    if par && xs.len() >= 2 {
        xs.par_iter().map(f).collect()
    } else {
        xs.iter().map(f).collect()
    }
}
pub(super) fn par_ranges<R: Send>(
    start: usize,
    end: usize,
    f: impl Fn(usize, usize) -> R + Sync,
) -> Vec<R> {
    let n = end - start;
    let ch = (n / (rayon::current_num_threads().max(1) * 2)).max(2_048);
    (0..n.div_ceil(ch))
        .into_par_iter()
        .map(|c| f(start + c * ch, (start + (c + 1) * ch).min(end)))
        .collect()
}
fn check_span(off: usize, len: usize, cur: usize, total: usize, z: bool) -> Result<usize> {
    if z && len == 0 {
        ensure!(off == 0, "nonzero offset");
        return Ok(cur);
    }
    let end = off.checked_add(len).context("span overflow")?;
    ensure!(off == cur && end <= total, "non-contiguous or OOB section");
    Ok(end)
}
struct Rd<'a>(&'a [u8]);
impl<'a> Rd<'a> {
    fn sl(&mut self, n: usize) -> Result<&'a [u8]> {
        ensure!(n <= self.0.len(), "truncated index");
        let (h, t) = self.0.split_at(n);
        self.0 = t;
        Ok(h)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.sl(4)?.try_into().unwrap()))
    }
    fn us(&mut self) -> Result<usize> {
        Ok(self.u32()? as usize)
    }
    fn off(&mut self) -> Result<usize> {
        Ok(usize::try_from(u64::from_le_bytes(
            self.sl(8)?.try_into().unwrap(),
        ))?)
    }
}
pub(super) fn ser_bmp(bmp: &RoaringBitmap) -> Result<Vec<u8>> {
    let mut b = bmp.clone();
    b.optimize();
    let mut out = Vec::with_capacity(b.serialized_size());
    b.serialize_into(&mut out)?;
    Ok(out)
}
fn w32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn wcrc(out: &mut Vec<u8>, from: usize) {
    let c = crc32fast::hash(&out[from..]);
    w32(out, c);
}
fn wus(out: &mut Vec<u8>, ns: &[usize]) -> Result<()> {
    for &n in ns {
        w32(out, u32::try_from(n).context("u32")?);
    }
    Ok(())
}

pub(super) enum IndexBacking {
    Mmap(*mut libc::c_void, usize),
    Owned(Vec<u8>),
}
unsafe impl Send for IndexBacking {}
unsafe impl Sync for IndexBacking {}
impl IndexBacking {
    fn open_file(file: &std::fs::File, len: usize) -> Result<Self> {
        ensure!(len > 0, "empty file");
        let fd = std::os::fd::AsRawFd::as_raw_fd(file);
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                fd,
                0,
            )
        };
        if p != libc::MAP_FAILED {
            unsafe { libc::madvise(p, len, libc::MADV_WILLNEED) };
            return Ok(Self::Mmap(p, len));
        }
        let mut buf = vec![0u8; len];
        (&*file).read_exact(&mut buf)?;
        Ok(Self::Owned(buf))
    }
    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mmap(p, len) => unsafe { std::slice::from_raw_parts((*p).cast(), *len) },
            Self::Owned(v) => v,
        }
    }
}
impl Drop for IndexBacking {
    fn drop(&mut self) {
        if let Self::Mmap(p, len) = *self {
            unsafe { libc::munmap(p, len) };
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct LazyShardRef {
    pub(super) offset: usize,
    pub(super) len: usize,
    pub(super) value_count: usize,
    pub(super) base_slot: usize,
    pub(super) through: usize,
}
impl LazyShardRef {
    #[inline]
    pub(super) fn val_id(&self, d: &[u8], l: usize) -> ValueId {
        u32_at(d, self.offset + 4 + l * 4)
    }
    #[inline]
    pub(super) fn meta(&self, d: &[u8], l: usize) -> u32 {
        u32_at(d, self.offset + 4 + (self.value_count + l) * 4)
    }
    pub(super) fn posting_len(&self, d: &[u8], l: usize) -> usize {
        let m = self.meta(d, l);
        if m & NON_SINGLE == 0 {
            return 1;
        }
        u32_at(
            d,
            self.offset + 4 + self.value_count * 8 + (m & !NON_SINGLE) as usize,
        ) as usize
    }
}

pub(super) fn decode_shard_posting(d: &[u8], sh: &LazyShardRef, local: usize) -> Result<Postings> {
    let m = sh.meta(d, local);
    if m & NON_SINGLE == 0 {
        ensure!((m as usize) < sh.through, "invalid singleton posting");
        return Ok(Postings::One(m));
    }
    let start = (sh.offset + 4 + sh.value_count * 8)
        .checked_add((m & !NON_SINGLE) as usize)
        .context("blob off")?;
    ensure!(start + 4 <= sh.offset + sh.len, "truncated shard posting");
    let mut r = Rd(&d[start..sh.offset + sh.len]);
    let len = r.us()?;
    ensure!(len >= 2 && len <= sh.through, "invalid shard posting len");
    if len <= SMALL_IDS {
        let mut ids = Vec::with_capacity(len);
        for _ in 0..len {
            let id = r.u32()?;
            ensure!(
                (id as usize) < sh.through && ids.last().is_none_or(|&p| p < id),
                "bad order"
            );
            ids.push(id);
        }
        return Ok(Postings::Small(ids));
    }
    let mut bmp = RoaringBitmap::deserialize_from(&mut r.0)?;
    ensure!(
        bmp.len() == len as u64 && bmp.max().is_some_and(|id| (id as usize) < sh.through),
        "bad bitmap"
    );
    bmp.remove_run_compression();
    Ok(Postings::Large(Box::new(bmp)))
}

pub struct IndexImage {
    pub through: usize,
    pub bytes: Vec<u8>,
    backing: Option<Arc<IndexBacking>>,
    prefix_crc: u32,
    has_catalog: bool,
}
impl IndexImage {
    fn into_backing(self) -> Arc<IndexBacking> {
        self.backing
            .unwrap_or_else(|| Arc::new(IndexBacking::Owned(self.bytes)))
    }
    pub fn prefix_crc(&self) -> u32 {
        self.prefix_crc
    }
    pub fn has_catalog_snapshot(&self) -> bool {
        self.has_catalog
    }
}
type DirLabel<'a> = (&'a str, usize, usize, usize, (usize, usize, u32), &'a [u8]);
type DirShard = (usize, usize, usize, usize, u32);
struct Dir<'a> {
    through: usize,
    prefix_crc: u32,
    labels: Vec<DirLabel<'a>>,
    shards: Vec<DirShard>,
    cat: (usize, usize, u32),
}
fn parse_dir(data: &[u8]) -> Result<Dir<'_>> {
    ensure!(
        data.len() >= HEADER_LEN + 8
            && &data[..8] == MAGIC
            && crc32fast::hash(&data[..36]) == u32_at(data, 36),
        "invalid index header"
    );
    let mut h = Rd(&data[8..36]);
    let (through, prefix_crc, lcnt, scnt) = (h.us()?, h.u32()?, h.us()?, h.us()?);
    let (cat_off, cat_len) = (h.off()?, h.us()?);
    ensure!(
        through > 0
            && through <= MAX_SERIES
            && lcnt > 0
            && scnt > 0
            && scnt <= data.len() / SHARD_DIR_LEN,
        "bad header"
    );
    let (mut c, mut exp_s, mut labels) =
        (Rd(&data[HEADER_LEN..]), 0usize, Vec::with_capacity(lcnt));
    for _ in 0..lcnt {
        let nlen = u16::from_le_bytes(c.sl(2)?.try_into().unwrap()) as usize;
        ensure!(nlen > 0, "empty label name");
        let name = std::str::from_utf8(c.sl(nlen)?)?;
        let (total, first, nsh) = (c.us()?, c.us()?, c.us()?);
        let (tri, blen) = ((c.off()?, c.us()?, c.u32()?), c.us()?);
        ensure!(total > 0 && nsh > 0 && first == exp_s, "bad shard span");
        exp_s = exp_s.checked_add(nsh).context("shard span")?;
        labels.push((name, total, first, nsh, tri, c.sl(blen)?));
    }
    ensure!(exp_s == scnt, "shard count mismatch");
    let mut shards = Vec::with_capacity(scnt);
    for _ in 0..scnt {
        let e = (c.us()?, c.us()?, c.off()?, c.us()?, c.u32()?);
        ensure!(e.0 < lcnt && e.1 > 0, "bad shard entry");
        shards.push(e);
    }
    let (cat_crc, dir_end) = (c.u32()?, data.len() - c.0.len());
    ensure!(
        crc32fast::hash(&data[HEADER_LEN..dir_end]) == c.u32()?,
        "dir crc"
    );
    let (mut cur, mut sums) = (dir_end + 4, vec![0usize; lcnt]);
    for (si, &(sli, vc, off, len, _)) in shards.iter().enumerate() {
        let (_, _, first, nsh, _, _) = labels[sli];
        let min = vc
            .checked_mul(8)
            .and_then(|n| n.checked_add(4))
            .context("vc")?;
        ensure!(si >= first && si < first + nsh && len >= min, "bad shard");
        cur = check_span(off, len, cur, data.len(), false)?;
        sums[sli] = sums[sli].checked_add(vc).context("value sum")?;
    }
    for (li, l) in labels.iter().enumerate() {
        ensure!(sums[li] == l.1, "label value count mismatch");
        cur = check_span(l.4.0, l.4.1, cur, data.len(), true)?;
    }
    ensure!(
        check_span(cat_off, cat_len, cur, data.len(), true)? == data.len(),
        "trailing"
    );
    Ok(Dir {
        through,
        prefix_crc,
        labels,
        shards,
        cat: (cat_off, cat_len, cat_crc),
    })
}
fn lz4_dec(orig: usize, comp: &[u8]) -> Result<Vec<u8>> {
    ensure!(orig <= MAX_SNAP_BLOB, "oversized LZ4 blob");
    let mut buf = vec![0u8; orig];
    if orig > 0 {
        ensure!(
            lz4_flex::block::decompress_into(comp, &mut buf)? == orig,
            "short LZ4 blob"
        );
    }
    Ok(buf)
}
fn serialize_snapshot(cat: &Catalog, through: usize) -> Result<Vec<u8>> {
    let (nl, nr) = cat.names.serialize_snapshot(cat.names.len());
    let (vl, vr) = cat.values.serialize_snapshot(cat.values.len());
    let (kl, kr) = cat.keys.serialize_snapshot(through)?;
    let pairs: Vec<_> = [&vl, &vr, &kl, &kr]
        .par_iter()
        .map(|b| (b.len(), lz4_flex::block::compress(b)))
        .collect();
    let mut out = Vec::with_capacity(
        40 + nl.len() + nr.len() + pairs.iter().map(|x| x.1.len()).sum::<usize>(),
    );
    wus(&mut out, &[nl.len(), nr.len()])?;
    out.extend_from_slice(&nl);
    out.extend_from_slice(&nr);
    for (o, c) in &pairs {
        wus(&mut out, &[*o, c.len()])?;
        out.extend_from_slice(c);
    }
    Ok(out)
}
fn restore_label(
    backing: &Arc<IndexBacking>,
    dir: &Dir<'_>,
    keys: &Keys,
    values: &StringPool,
    nid: NameId,
    exp: usize,
    (_, total, first, nsh, ts, mut bs): DirLabel<'_>,
) -> Result<(NameId, LabelIndex)> {
    let d = backing.as_slice();
    let mut bmp = RoaringBitmap::deserialize_from(&mut bs)?;
    ensure!(
        bs.is_empty()
            && bmp.len() as usize == exp
            && bmp.max().is_some_and(|id| (id as usize) < dir.through),
        "bad bitmap"
    );
    bmp.remove_run_compression();
    let tri = (ts.1 > 0)
        .then(|| MmapTrigram::from_backing(backing.clone(), ts.0, ts.1, total))
        .transpose()?;
    let mut srefs = Vec::with_capacity(nsh);
    let mut base = 0;
    for &(_, vc, off, len, _) in &dir.shards[first..first + nsh] {
        ensure!(u32_at(d, off) as usize == vc, "shard vc mismatch");
        srefs.push(LazyShardRef {
            offset: off,
            len,
            value_count: vc,
            base_slot: base,
            through: dir.through,
        });
        base += vc;
    }
    let bounds = map_par(&srefs, total > TRIGRAM_THRESHOLD, |sh| {
        let (mut prev, mut cnt) = (None::<&[u8]>, 0);
        for l in 0..sh.value_count {
            let vid = sh.val_id(d, l);
            ensure!((vid as usize) < values.len(), "vid OOB");
            let cur = values.get_bytes(vid);
            ensure!(prev.is_none_or(|x| x < cur), "unsorted or dup shard value");
            prev = Some(cur);
            for sid in decode_shard_posting(d, sh, l)?.iter() {
                ensure!(
                    keys.label_value_id(sid, nid) == Some(vid) && bmp.contains(sid),
                    "bad posting"
                );
                cnt += 1;
            }
        }
        Ok((sh.val_id(d, 0), sh.val_id(d, sh.value_count - 1), cnt))
    })?;
    ensure!(
        bounds
            .windows(2)
            .all(|w| values.get_bytes(w[0].1) < values.get_bytes(w[1].0))
            && bounds.iter().map(|b| b.2).sum::<usize>() == exp,
        "shard order or count mismatch"
    );
    Ok((
        nid,
        LabelIndex::from_lazy_mmap(
            LazyMmapLabel {
                backing: backing.clone(),
                total_values: total,
                shards: srefs,
                trigram_mmap: tri,
            },
            bmp,
        ),
    ))
}
fn restore_postings(
    backing: &Arc<IndexBacking>,
    dir: &Dir<'_>,
    (keys, names, values): (&Keys, &StringPool, &StringPool),
    counts: &[usize],
    exp_crc: u32,
    through: usize,
) -> Result<Vec<LabelIndex>> {
    ensure!(
        through <= keys.len() && dir.through == through && dir.prefix_crc == exp_crc,
        "index prefix mismatch"
    );
    let (mut seen, mut res) = (
        vec![false; names.len()],
        Vec::with_capacity(dir.labels.len()),
    );
    for &lh in &dir.labels {
        let nid = names.get(lh.0).context("unknown label")?;
        ensure!(!seen[nid as usize], "duplicate label");
        seen[nid as usize] = true;
        res.push((nid, lh));
    }
    ensure!(
        counts
            .iter()
            .enumerate()
            .all(|(nid, &c)| c == 0 || seen[nid]),
        "missing label"
    );
    let built = map_par(&res, through >= 1_024, |&(nid, lh)| {
        restore_label(backing, dir, keys, values, nid, counts[nid as usize], lh)
    })?;
    let mut postings: Vec<_> = (0..names.len()).map(|_| LabelIndex::default()).collect();
    built
        .into_iter()
        .for_each(|(nid, li)| postings[nid as usize] = li);
    let mnid = names
        .get(crate::model::NAME)
        .context("missing metric names")?;
    ensure!(
        postings[mnid as usize].name_postings().len() as usize == through,
        "incomplete"
    );
    Ok(postings)
}
impl IndexImage {
    fn open_inner(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path)?;
        let size = usize::try_from(file.metadata()?.len())?;
        ensure!(size >= HEADER_LEN + 8, "invalid index length");
        let backing = Arc::new(IndexBacking::open_file(&file, size)?);
        let data = backing.as_slice();
        let dir = parse_dir(data)?;
        let tasks: Vec<_> = dir
            .shards
            .iter()
            .map(|s| (s.2, s.3, s.4))
            .chain(dir.labels.iter().filter(|l| l.4.1 > 0).map(|l| l.4))
            .chain((dir.cat.1 > 0).then_some(dir.cat))
            .collect();
        map_par(&tasks, data.len() >= 256 * 1024, |&(off, len, exp)| {
            ensure!(crc32fast::hash(&data[off..off + len]) == exp, "payload crc");
            Ok(())
        })?;
        let (through, prefix_crc, has_catalog) = (dir.through, dir.prefix_crc, dir.cat.1 > 0);
        Ok(Self {
            through,
            bytes: Vec::new(),
            backing: Some(backing),
            prefix_crc,
            has_catalog,
        })
    }
    pub fn open(path: &Path) -> Option<Self> {
        path.exists()
            .then(|| {
                Self::open_inner(path)
                    .map_err(|e| tracing::warn!(%e, "will rebuild inverted index"))
                    .ok()
            })
            .flatten()
    }
    pub(super) fn decode_prefix(
        self,
        keys: &Keys,
        names: &StringPool,
        values: &StringPool,
        crc: u32,
    ) -> Result<Vec<LabelIndex>> {
        let (through, backing) = (self.through, self.into_backing());
        let dir = parse_dir(backing.as_slice())?;
        let mut counts = vec![0usize; names.len()];
        for loc in par_ranges(0, through, |s, e| {
            let mut c = vec![0usize; names.len()];
            (s..e).for_each(|i| keys.for_each_pair(i as SeriesId, |n, _| c[n as usize] += 1));
            c
        }) {
            counts.iter_mut().zip(loc).for_each(|(d, s)| *d += s);
        }
        restore_postings(&backing, &dir, (keys, names, values), &counts, crc, through)
    }
    /// Reconstruct `Catalog` from `ZMPS0003` snapshot, computing ACTUAL `key_crc` from decoded keys.
    pub fn decode_catalog_speculative(self) -> Result<(Catalog, u32)> {
        ensure!(self.has_catalog, "no catalog snapshot");
        let (through, saved_crc, backing) = (self.through, self.prefix_crc, self.into_backing());
        let dir = parse_dir(backing.as_slice())?;
        ensure!(
            dir.through == through && dir.cat.1 > 0,
            "missing catalog snapshot"
        );
        let mut ci = Rd(&backing.as_slice()[dir.cat.0..dir.cat.0 + dir.cat.1]);
        let (nl, nr) = (ci.us()?, ci.us()?);
        let (n_lens, n_raw) = (ci.sl(nl)?, ci.sl(nr)?);
        let mut b = Vec::with_capacity(4);
        for _ in 0..4 {
            let (o, l) = (ci.us()?, ci.us()?);
            b.push((o, ci.sl(l)?));
        }
        ensure!(ci.0.is_empty(), "trailing snapshot bytes");
        let dec: Vec<_> = b
            .par_iter()
            .map(|&(o, c)| lz4_dec(o, c))
            .collect::<Result<_>>()?;
        let (names, values, keys) = (
            StringPool::from_snapshot_bytes(n_lens, n_raw)?,
            StringPool::from_snapshot_bytes(&dec[0], &dec[1])?,
            Keys::from_snapshot_bytes(&dec[2], &dec[3])?,
        );
        ensure!(keys.len() == through, "snapshot keys len mismatch");
        let chunks: Vec<_> = par_ranges(0, through, |s, e| -> Result<_> {
            let mut loc = vec![Vec::new(); ID_SHARDS];
            let mut crc = crc32fast::Hasher::new();
            let (mut cnts, mut buf) = (vec![0; names.len()], super::KeyBytes::new());
            for i in s..e {
                let h = keys.validate_and_fingerprint(
                    i as SeriesId,
                    &names,
                    &values,
                    &mut buf,
                    &mut crc,
                    &mut cnts,
                )?;
                loc[id_shard_index(h)].push((h, i as SeriesId));
            }
            Ok((loc, crc, cnts))
        })
        .into_iter()
        .collect::<Result<_>>()?;
        let mut shards = vec![Vec::new(); ID_SHARDS];
        let (mut ccrc, mut cnts) = (crc32fast::Hasher::new(), vec![0usize; names.len()]);
        for (mut loc, cc, cs) in chunks {
            ccrc.combine(&cc);
            cnts.iter_mut().zip(cs).for_each(|(d, s)| *d += s);
            shards
                .iter_mut()
                .zip(&mut loc)
                .for_each(|(d, s)| d.append(s));
        }
        let actual_crc = ccrc.clone().finalize();
        ensure!(actual_crc == saved_crc, "snapshot key CRC mismatch");
        let mut ids = Catalog::new_ids(0);
        let (ids_res, post_res) = rayon::join(
            || Catalog::insert_shard_entries(&mut ids, &keys, shards),
            || {
                restore_postings(
                    &backing,
                    &dir,
                    (&keys, &names, &values),
                    &cnts,
                    actual_crc,
                    through,
                )
            },
        );
        ids_res?;
        Ok((
            Catalog::from_restored_snapshot(names, values, keys, ids, post_res?, ccrc, through),
            actual_crc,
        ))
    }

    pub fn restore_catalog(self, expected_crc: u32) -> Result<Catalog> {
        ensure!(self.prefix_crc == expected_crc, "dictionary prefix differs");
        let (cat, actual) = self.decode_catalog_speculative()?;
        ensure!(actual == expected_crc, "snapshot key CRC mismatch");
        Ok(cat)
    }
    pub fn restore(self, cat: &mut Catalog) {
        if self.through != cat.len() {
            tracing::warn!(
                through = self.through,
                len = cat.len(),
                "wrong index prefix len"
            );
            return;
        }
        let res = self.decode_prefix(&cat.keys, &cat.names, &cat.values, cat.key_crc_digest());
        cat.install_index(cat.len(), res);
    }
}
fn encode_shard(li: &LabelIndex, slots: &[u32]) -> Result<(Vec<u8>, u32)> {
    let hdr = 4 + slots.len() * 8;
    let mut out = vec![0u8; hdr];
    out[..4].copy_from_slice(&u32::try_from(slots.len()).context("vc")?.to_le_bytes());
    for (i, &slot) in slots.iter().enumerate() {
        let (vid, p) = li.slot_val_and_postings(slot);
        out[4 + i * 4..8 + i * 4].copy_from_slice(&vid.to_le_bytes());
        let meta = if let Postings::One(id) = p.as_ref() {
            ensure!(*id & NON_SINGLE == 0, "series id > 31-bit");
            *id
        } else {
            let off = u32::try_from(out.len() - hdr).context("shard blob")?;
            ensure!(off & NON_SINGLE == 0, "shard blob > 2 GiB");
            match p.as_ref() {
                Postings::Small(ids) => {
                    wus(&mut out, &[ids.len()])?;
                    ids.iter().for_each(|&id| w32(&mut out, id));
                }
                Postings::Large(bmp) => {
                    wus(&mut out, &[bmp.len() as usize])?;
                    bmp.serialize_into(&mut out)?;
                }
                Postings::One(_) => unreachable!(),
            }
            NON_SINGLE | off
        };
        let mo = 4 + (slots.len() + i) * 4;
        out[mo..mo + 4].copy_from_slice(&meta.to_le_bytes());
    }
    let crc = crc32fast::hash(&out);
    Ok((out, crc))
}

type EncLabel = (
    NameId,
    usize,
    Vec<u8>,
    Vec<(usize, Vec<u8>, u32)>,
    Option<(Vec<u8>, u32)>,
);
fn encode_label(cat: &Catalog, nid: NameId, through: usize) -> Result<EncLabel> {
    let li = &cat.postings[nid as usize];
    let bmp = ser_bmp(li.name_postings())?;
    if let Some(l) = li.as_lazy().filter(|l| {
        li.is_pure_lazy() && (l.trigram_mmap.is_some() || l.total_values <= TRIGRAM_THRESHOLD)
    }) {
        let raw = l.backing.as_slice();
        let copy = |s: &[u8]| (s.to_vec(), crc32fast::hash(s));
        let shs = l
            .shards
            .iter()
            .map(|s| {
                let (b, c) = copy(&raw[s.offset..s.offset + s.len]);
                (s.value_count, b, c)
            })
            .collect();
        let tri = l.trigram_mmap.as_ref().map(|m| copy(m.raw_section()));
        return Ok((nid, l.total_values, bmp, shs, tri));
    }
    let mut slots = Vec::with_capacity(li.len());
    let _ = li.for_each_sorted_slot::<()>(&cat.values, |s| {
        slots.push(s);
        Ok(ControlFlow::Continue(()))
    });
    let ranges: Vec<&[u32]> = slots.chunks(SHARD_VALUES).collect();
    let (sr, tr) = rayon::join(
        || {
            map_par(&ranges, through >= 1_024, |ch| {
                let (p, c) = encode_shard(li, ch)?;
                Ok((ch.len(), p, c))
            })
        },
        || -> Result<_> {
            if slots.len() <= TRIGRAM_THRESHOLD {
                return Ok(None);
            }
            let sec = TrigramIndex::build_parallel(
                slots.len(),
                |i| li.slot_val_id(slots[i]),
                0,
                &cat.values,
            )
            .serialize_section()?;
            let crc = crc32fast::hash(&sec);
            Ok(Some((sec, crc)))
        },
    );
    Ok((nid, slots.len(), bmp, sr?, tr?))
}

impl Catalog {
    pub fn indexed_on_open(&self) -> usize {
        self.indexed_on_open
    }
    pub fn finish_recovery(&mut self) {
        let (start, end) = (self.indexed_on_open, self.len());
        if start >= end {
            return;
        }
        self.postings
            .resize_with(self.names.len(), LabelIndex::default);
        if end - start < 4_096 || self.names.len() == 0 {
            (start..end).for_each(|i| self.index_existing_key(i as SeriesId));
        } else {
            self.index_range_parallel(start, end);
        }
    }
    pub(super) fn index_range_parallel(&mut self, start: usize, end: usize) {
        let (num_names, keys, values) = (self.names.len(), &self.keys, &self.values);
        let buckets = par_ranges(start, end, |s, e| {
            let mut loc = vec![Vec::new(); num_names];
            (s..e).for_each(|i| {
                keys.for_each_pair(i as SeriesId, |n, v| {
                    loc[n as usize].push((v, i as SeriesId))
                })
            });
            loc
        });
        self.postings
            .par_iter_mut()
            .enumerate()
            .for_each(|(nid, li)| {
                buckets.iter().for_each(|b| {
                    b[nid]
                        .iter()
                        .for_each(|&(v, id)| li.push(id, v, false, values))
                });
            });
    }
    pub fn index_image(&self) -> Result<Option<IndexImage>> {
        let (last, through) = (self.index_attempt.load(Relaxed), self.len());
        if through == 0 || (last != 0 && through.saturating_sub(last) < (last / 8).max(1024)) {
            return Ok(None);
        }
        let active: Vec<_> = self
            .name_order
            .iter()
            .copied()
            .filter(|&n| !self.postings[n as usize].is_empty())
            .collect();
        if active.is_empty() {
            return Ok(None);
        }
        let (cat_res, lbl_res) = rayon::join(
            || serialize_snapshot(self, through),
            || {
                map_par(&active, through >= 1_024, |&nid| {
                    encode_label(self, nid, through)
                })
            },
        );
        let (cat_crc, cat_blob) = cat_res.map_or_else(
            |e| {
                tracing::warn!(%e, "skipping catalog snapshot");
                (0, Vec::new())
            },
            |b| (crc32fast::hash(&b), b),
        );
        let encoded = lbl_res?;
        let (mut nsh, mut ltbl, mut sh_b, mut tri_b) = (0, 0, 0, 0);
        for (nid, _, bmp, shs, tri) in &encoded {
            nsh += shs.len();
            ltbl += 34 + self.names.get_bytes(*nid).len() + bmp.len();
            sh_b += shs.iter().map(|s| s.1.len()).sum::<usize>();
            tri_b += tri.as_ref().map_or(0, |t| t.0.len());
        }
        let mut sh_off = HEADER_LEN + ltbl + nsh * SHARD_DIR_LEN + 8;
        let mut tri_off = sh_off + sh_b;
        let (has_cat, prefix_crc) = (!cat_blob.is_empty(), self.key_crc_digest());
        let mut out = Vec::with_capacity(tri_off + tri_b + cat_blob.len());
        let (mut sdir, mut first_sh) = (Vec::with_capacity(nsh * SHARD_DIR_LEN), 0);
        out.extend_from_slice(MAGIC);
        wus(
            &mut out,
            &[through, prefix_crc as usize, encoded.len(), nsh],
        )?;
        w64(&mut out, if has_cat { (tri_off + tri_b) as u64 } else { 0 });
        wus(&mut out, &[cat_blob.len()])?;
        wcrc(&mut out, 0);
        for (lidx, (nid, total, bmp, shs, tri)) in encoded.iter().enumerate() {
            let name = self.names.get_bytes(*nid);
            out.extend_from_slice(&(name.len() as u16).to_le_bytes());
            out.extend_from_slice(name);
            wus(&mut out, &[*total, first_sh, shs.len()])?;
            first_sh += shs.len();
            let (to, tl, tc) = tri.as_ref().map_or((0, 0, 0), |(tb, tc)| {
                let o = tri_off as u64;
                tri_off += tb.len();
                (o, tb.len(), *tc as usize)
            });
            w64(&mut out, to);
            wus(&mut out, &[tl, tc, bmp.len()])?;
            out.extend_from_slice(bmp);
            for (vc, pay, crc) in shs {
                wus(&mut sdir, &[lidx, *vc])?;
                w64(&mut sdir, sh_off as u64);
                wus(&mut sdir, &[pay.len(), *crc as usize])?;
                sh_off += pay.len();
            }
        }
        out.extend_from_slice(&sdir);
        w32(&mut out, cat_crc);
        wcrc(&mut out, HEADER_LEN);
        encoded
            .iter()
            .for_each(|e| e.3.iter().for_each(|s| out.extend_from_slice(&s.1)));
        encoded
            .iter()
            .filter_map(|e| e.4.as_ref())
            .for_each(|(tb, _)| out.extend_from_slice(tb));
        out.extend_from_slice(&cat_blob);
        self.index_attempt.store(through, Relaxed);
        Ok(Some(IndexImage {
            through,
            bytes: out,
            backing: None,
            prefix_crc,
            has_catalog: has_cat,
        }))
    }
}
