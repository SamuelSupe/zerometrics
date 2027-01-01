//! ZMO3 column archive format and ZMO4 raw segment archive format with SHA-256 authentication.
use super::{Binding, Budget, Hash, Header, MAX_OBJECT_BYTES as MAX, RawPart, Reference};
use crate::codec::{self as wire, Order, Orders, sha256};
use crate::model::{self, MetricKind, Point};
use crate::storage::{
    Snapshot, codec,
    rollup::Window,
    segment::{Cursor, Part, Segment},
};
use anyhow::{Context, Result, ensure};
use lz4_flex::block as lz4;
use parking_lot::RwLock;
use ring::digest::{Context as Sha, SHA256};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, mem, sync::Arc};

const MAGIC: &[u8; 8] = b"ZMOBJ003";
const FOOTER: &[u8; 8] = b"ZMIDX003";

#[derive(Debug, Serialize, Deserialize)]
#[serde(bound(serialize = "B: AsRef<[u8]>", deserialize = "B: From<&'de [u8]>"))]
pub(super) struct Column<B = Vec<u8>> {
    pub id: u32,
    #[serde(with = "wire::buffer")]
    pub key: B,
    pub kind: MetricKind,
    pub order: Order,
    #[serde(with = "wire::buffer")]
    pub data: B,
}
#[derive(Debug, Deserialize)]
#[serde(try_from = "Vec<u32>")]
pub(super) enum Postings {
    Dense(u32, u32),
    List(Vec<u32>),
}
impl TryFrom<Vec<u32>> for Postings {
    type Error = &'static str;
    fn try_from(ids: Vec<u32>) -> Result<Self, Self::Error> {
        if ids.is_empty() || !ids.windows(2).all(|p| p[0] < p[1]) {
            return Err("invalid archive postings");
        }
        let (lo, hi) = (ids[0], *ids.last().unwrap());
        Ok(if (hi - lo) as usize == ids.len() - 1 {
            Self::Dense(lo, hi)
        } else {
            Self::List(ids)
        })
    }
}
impl Serialize for Postings {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Dense(lo, hi) => s.collect_seq(*lo..=*hi),
            Self::List(ids) => ids.serialize(s),
        }
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Block {
    pub end: i64,
    pub offset: u64,
    pub size: u64,
    pub decoded: u64,
    pub hash: Hash,
    pub ids: Postings,
}
impl Block {
    pub fn matches(&self, ids: &[u32]) -> bool {
        match &self.ids {
            Postings::Dense(lo, hi) => ids
                .get(ids.partition_point(|x| x < lo))
                .is_some_and(|x| x <= hi),
            Postings::List(l) => {
                let s = ids.partition_point(|&x| x < l[0]);
                let e = s + ids[s..].partition_point(|&x| x <= *l.last().unwrap());
                crate::kernel::postings::overlaps(l, &ids[s..e])
            }
        }
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Index {
    pub header: Header,
    pub blocks: Vec<Block>,
    pub metrics: BTreeMap<String, Vec<u32>>,
}
impl Index {
    pub(super) fn cache_bytes(&self) -> u64 {
        let mut n = size_of::<Self>() + self.blocks.capacity() * size_of::<Block>();
        for b in &self.blocks {
            if let Postings::List(ids) = &b.ids {
                n += ids.capacity() * 4;
            }
        }
        for (k, v) in &self.metrics {
            n += 128 + k.capacity() + v.capacity() * 4;
        }
        let h = &self.header;
        (n + h.identity.cluster.capacity() + h.binding.capacity() + h.tier.capacity()) as u64
    }
    pub fn select<'a>(&'a self, m: &str, e: i64, q: &'a [u32]) -> impl Iterator<Item = &'a Block> {
        let idx = self.metrics.get(m).into_iter().flatten();
        idx.map(|&i| &self.blocks[i as usize])
            .filter(move |b| b.end == e && b.matches(q))
    }
}
pub(super) struct Builder(Vec<u8>, Index, usize, Vec<u32>, Vec<u8>, usize, i64);
impl Builder {
    pub fn new(header: Header, target: usize) -> Result<Self> {
        let raw = wire::encode(&header)?;
        let len = u32::try_from(raw.len())?.to_le_bytes();
        let mut data = Vec::with_capacity(12 + raw.len());
        for s in [&MAGIC[..], &len, &raw] {
            data.extend_from_slice(s);
        }
        let idx = Index {
            header,
            blocks: vec![],
            metrics: BTreeMap::new(),
        };
        Ok(Self(data, idx, target, vec![], vec![0; 8], 0, i64::MIN))
    }
    pub fn add<B: AsRef<[u8]>>(&mut self, end: i64, col: Column<B>) -> Result<()> {
        if self.6 != end || self.3.last().is_some_and(|&x| x >= col.id) || self.5 >= self.2 {
            self.flush()?;
        }
        self.6 = end;
        let n = u32::try_from(self.1.blocks.len())?;
        let name = model::label(col.key.as_ref(), model::NAME);
        let list = self.1.metrics.entry(name.to_owned()).or_default();
        if list.last() != Some(&n) {
            list.push(n);
        }
        self.3.push(col.id);
        self.5 += col.key.as_ref().len() + col.data.as_ref().len() + 64;
        bincode::serialize_into(&mut self.4, &col)?;
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.3.is_empty() {
            return Ok(());
        }
        self.4[..8].copy_from_slice(&(self.3.len() as u64).to_le_bytes());
        ensure!(self.4.len() <= MAX, "archive block exceeds limit");
        let pk = lz4::compress(&self.4);
        self.1.blocks.push(Block {
            end: self.6,
            offset: self.0.len() as u64,
            size: pk.len() as u64,
            decoded: self.4.len() as u64,
            hash: sha256(&pk),
            ids: Postings::List(mem::take(&mut self.3)),
        });
        self.0.extend_from_slice(&pk);
        self.4.truncate(8);
        self.5 = 0;
        Ok(())
    }
    pub fn finish(mut self) -> Result<(Reference, Vec<u8>)> {
        self.flush()?;
        let (offset, bytes) = (self.0.len() as u64, wire::encode(&self.1)?);
        ensure!(bytes.len() <= MAX, "archive index exceeds limit");
        let idx = lz4::compress_prepend_size(&bytes);
        let (ob, lb) = (offset.to_le_bytes(), (idx.len() as u64).to_le_bytes());
        let ih = sha256(&idx);
        for s in [&idx[..], &ob, &lb, &ih, FOOTER] {
            self.0.extend_from_slice(s);
        }
        let r = Reference {
            header: self.1.header,
            index: sha256(&self.0[offset as usize..]),
            digest: sha256(&self.0),
            offset,
            size: self.0.len() as u64,
        };
        r.validate(&r.header.identity)?;
        Ok((r, self.0))
    }
}
pub(super) fn order_for(orders: Option<&RwLock<Orders>>, id: u32) -> Result<Order> {
    match orders {
        Some(o) => o.read().get(id as usize).context("missing source order"),
        None => Ok(Order {
            ordinal: id,
            ..Default::default()
        }),
    }
}
pub(super) fn decode_col(data: &[u8]) -> Result<Vec<Point>> {
    let mut pts = Vec::new();
    codec::decode(data, i64::MIN, i64::MAX, &mut pts)?;
    Ok(pts)
}
pub(super) fn scan_cols(
    idx: &Index,
    d: &[u8],
    mut keep: impl FnMut(i64) -> bool,
    mut f: impl FnMut(i64, Column) -> Result<()>,
) -> Result<()> {
    let mut plain = Vec::new();
    for b in idx.blocks.iter().filter(|b| keep(b.end)) {
        let sl = &d[b.offset as usize..(b.offset + b.size) as usize];
        for c in decode_into::<Vec<u8>>(b, sl, &mut plain)? {
            f(b.end, c)?;
        }
    }
    Ok(())
}
pub(super) fn iter_win_cols(
    s: &Snapshot,
    w: &Window,
    ord: Option<&RwLock<Orders>>,
    mut f: impl FnMut(Column<&[u8]>) -> Result<()>,
) -> Result<()> {
    let (mut pts, mut words, mut data) = (vec![], vec![], vec![]);
    for p in &w.parts {
        let file = Segment::open(&w.dir, p.clone())?;
        let mut cur = Cursor::new(&file)?;
        while let Some(id) = cur.id() {
            pts.clear();
            data.clear();
            cur.take(&mut pts)?;
            let order = order_for(ord, id)?;
            let row: smallvec::SmallVec<[_; 16]> = pts.iter().map(Point::as_ref).collect();
            codec::encode(&row, &mut data, &mut words)?;
            let key = s.core.catalog.read().key(id);
            let name = model::label(&key, model::NAME);
            let kind = s
                .state
                .metadata
                .get(name)
                .map(|m| m.kind)
                .unwrap_or_default();
            f(Column {
                id,
                key: &key,
                kind,
                order,
                data: &data,
            })?;
        }
    }
    Ok(())
}
pub(super) fn pack(
    s: &Snapshot,
    h: Header,
    wins: &[(i64, Arc<Window>)],
    ord: Option<&RwLock<Orders>>,
    tgt: usize,
) -> Result<(Reference, Vec<u8>)> {
    let mut w = Builder::new(h, tgt)?;
    for (end, win) in wins {
        iter_win_cols(s, win, ord, |c| w.add(*end, c))?;
    }
    w.finish()
}
pub(super) fn index(r: &Reference, data: &[u8]) -> Result<Index> {
    let ok = data.len() >= 60 && data.len() as u64 == r.size - r.offset && sha256(data) == r.index;
    ensure!(ok, "index digest mismatch");
    let (pk, ft) = data.split_at(data.len() - 56);
    let a = &ft[48..] == FOOTER && sha256(pk) == ft[16..48];
    let b = u64::from_le_bytes(ft[..8].try_into()?) == r.offset
        && u64::from_le_bytes(ft[8..16].try_into()?) == pk.len() as u64;
    ensure!(
        a && b && u32::from_le_bytes(pk[..4].try_into()?) as usize <= MAX,
        "invalid archive footer"
    );
    let idx: Index = wire::decode(&lz4::decompress_size_prepended(pk)?)?;
    ensure!(idx.header == r.header, "archive scope mismatch");
    let (max_pk, mut next) = (
        lz4::get_maximum_output_size(MAX) as u64,
        12 + bincode::serialized_size(&idx.header)?,
    );
    let h = &r.header;
    for b in &idx.blocks {
        let a = b.offset == next && b.size > 0 && b.size <= max_pk && b.decoded <= MAX as u64;
        let c = b.end >= h.first && b.end <= h.last && b.end.rem_euclid(h.step) == 0;
        ensure!(a && c, "invalid archive extent");
        next = next.checked_add(b.size).context("length overflow")?;
    }
    let n = idx.blocks.len();
    let ok_m =
        |v: &Vec<u32>| v.iter().all(|&i| (i as usize) < n) && v.windows(2).all(|p| p[0] < p[1]);
    ensure!(
        next == r.offset && idx.metrics.values().all(ok_m),
        "invalid archive postings"
    );
    Ok(idx)
}
pub(super) fn decode_into<'a, B: From<&'a [u8]> + AsRef<[u8]>>(
    b: &Block,
    bytes: &[u8],
    plain: &'a mut Vec<u8>,
) -> Result<Vec<Column<B>>> {
    let ok = bytes.len() as u64 == b.size && sha256(bytes) == b.hash;
    ensure!(ok, "block digest mismatch");
    ensure!(b.decoded <= MAX as u64, "oversized block");
    plain.resize(b.decoded as usize, 0);
    let n = lz4::decompress_into(bytes, plain)?;
    ensure!(n == plain.len(), "decoded length mismatch");
    let cols: Vec<Column<B>> = wire::decode(plain)?;
    let ids = cols.iter().map(|c| c.id);
    let ok = match &b.ids {
        Postings::Dense(lo, hi) => ids.eq(*lo..=*hi),
        Postings::List(l) => ids.eq(l.iter().copied()),
    };
    ensure!(ok, "postings mismatch");
    for c in &cols {
        model::check_key(c.key.as_ref())?;
    }
    Ok(cols)
}
pub(super) fn verify(r: &Reference, data: &[u8]) -> Result<Index> {
    let ok = data.len() as u64 == r.size && data.len() >= 12 && data.starts_with(MAGIC);
    ensure!(ok && sha256(data) == r.digest, "object digest mismatch");
    let len = u32::from_le_bytes(data[8..12].try_into()?) as usize;
    let hdr: Header = wire::decode(data.get(12..12 + len).context("truncated header")?)?;
    ensure!(hdr == r.header, "wrong object header");
    let idx = index(r, data.get(r.offset as usize..).context("missing index")?)?;
    for b in &idx.blocks {
        let sl = &data[b.offset as usize..(b.offset + b.size) as usize];
        ensure!(sha256(sl) == b.hash, "invalid object block");
    }
    Ok(idx)
}

pub(in crate::storage) mod raw {
    use super::*;
    use crate::config::Config;
    use std::collections::VecDeque;

    fn copy_page(src: &[u8], hash: Hash, out: &mut [u8]) -> Result<()> {
        ensure!(sha256(src) == hash, "damaged raw page");
        out.copy_from_slice(src);
        Ok(())
    }
    #[derive(Default)]
    pub(in super::super) struct ReadAhead(VecDeque<(Hash, u64, bytes::Bytes)>);
    impl ReadAhead {
        fn page(&mut self, src: &Source, off: u64, hash: Hash, out: &mut [u8]) -> Result<()> {
            const EXT: u64 = 512 << 10;
            let r = &src.part.object;
            let end = off
                .checked_add(out.len() as u64)
                .context("raw range overflow")?;
            ensure!(end <= r.offset, "raw page outside data");
            let hit = self
                .0
                .iter()
                .find(|(d, f, b)| *d == r.digest && *f <= off && end - *f <= b.len() as u64);
            if let Some((_, f, b)) = hit {
                return copy_page(&b[(off - *f) as usize..(end - *f) as usize], hash, out);
            }
            let lim = r.offset.min(off.saturating_add(EXT).max(end));
            let b = src
                .binding
                .wait(src.binding.read_range(r, off..lim, true))?;
            copy_page(&b[..out.len()], hash, out)?;
            if b.len() as u64 <= EXT {
                if self.0.len() == 4 {
                    self.0.pop_front();
                }
                self.0.push_back((r.digest, off, b));
            }
            Ok(())
        }
    }
    pub(in crate::storage) fn start_hash(header: &Header) -> Result<Sha> {
        let mut sha = Sha::new(&SHA256);
        sha.update(&wire::encode(header)?);
        Ok(sha)
    }
    fn proof(index: &[u8], hashes: &[Hash]) -> Hash {
        let mut ctx = Sha::new(&SHA256);
        ctx.update(&(index.len() as u64).to_le_bytes());
        ctx.update(index);
        hashes.iter().for_each(|p| ctx.update(p));
        ctx.finish().as_ref().try_into().unwrap()
    }
    pub(in crate::storage) fn describe(
        header: Header,
        index: Vec<u8>,
        hashes: Vec<Hash>,
        size: u64,
        digest: Hash,
    ) -> Result<RawPart> {
        let offset = size
            .checked_sub(index.len() as u64)
            .context("bad raw index")?;
        let object = Arc::new(Reference {
            header,
            digest,
            index: proof(&index, &hashes),
            offset,
            size,
        });
        Ok(RawPart {
            object,
            index,
            hashes,
        })
    }
    pub(in crate::storage) struct Source {
        pub part: Arc<RawPart>,
        pub(in super::super) binding: Arc<Binding>,
        pub(in super::super) memory: u64,
    }
    impl Source {
        pub(in crate::storage) fn new(c: &Config, part: Arc<RawPart>) -> Result<Self> {
            let binding = c.archive.clone().context("missing storage binding")?;
            binding.check(&part.object)?;
            Ok(Self {
                binding,
                part,
                memory: (c.query_memory_mib as u64) << 20,
            })
        }
        pub(in crate::storage) fn validate(&self, p: &Part) -> Result<()> {
            let (r, idx) = (&self.part.object, &self.part.index);
            let h = &r.header;
            let a = h.format == 4 && h.first == p.min && h.last == p.max && r.size == p.size;
            let b = idx.len() >= 20 && r.size - r.offset == idx.len() as u64;
            ensure!(
                a && b && proof(idx, &self.part.hashes) == r.index,
                "raw archive index mismatch"
            );
            Ok(())
        }
        pub(in crate::storage) fn page(
            &self,
            pg: usize,
            off: u64,
            dec: u64,
            bud: Option<&Budget>,
            out: &mut [u8],
        ) -> Result<()> {
            let hash = *self.part.hashes.get(pg).context("missing page digest")?;
            match bud {
                Some(b) if b.ahead.is_some() => {
                    b.ahead.as_ref().unwrap().lock().page(self, off, hash, out)
                }
                Some(b) => self.query_page(hash, off, dec, b, out),
                None => {
                    let (b, rg) = (&self.binding, off..off + out.len() as u64);
                    copy_page(
                        &b.wait(b.read_range(&self.part.object, rg, true))?,
                        hash,
                        out,
                    )
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_blocks_match_zmo3_for_both_query_and_restore() -> Result<()> {
        let header = Header {
            format: 3,
            identity: crate::tenant::Identity {
                cluster: "test".into(),
                tenant: "101".parse().unwrap(),
                shard: 0,
                dictionary: 1,
            },
            tier: "hist".into(),
            policy: 1,
            binding: "cold".into(),
            binding_version: 1,
            generation: 1,
            upload: [1; 16],
            step: 60_000,
            first: 60_000,
            last: 120_000,
            contributions: true,
        };
        let mut writer = Builder::new(header, usize::MAX)?;
        let mut expected = Vec::new();
        for (end, ids) in [(60_000, &[2u32, 4, 7][..]), (120_000, &[4, 5, 6, 7][..])] {
            let mut columns = Vec::new();
            for &id in ids {
                let mut key = vec![];
                model::encode_key(
                    &mut [(model::NAME, "temp"), ("zone", &format!("片区{id}"))],
                    &mut key,
                )?;
                let data = vec![id as u8; id as usize * 7];
                let order = Order {
                    ordinal: id,
                    ..Default::default()
                };
                writer.add(
                    end,
                    Column {
                        id,
                        key: key.as_slice(),
                        kind: MetricKind::Gauge,
                        order,
                        data: data.as_slice(),
                    },
                )?;
                columns.push(Column {
                    id,
                    key,
                    kind: MetricKind::Gauge,
                    order,
                    data,
                });
            }
            expected.push(wire::encode(&columns)?);
        }
        let (reference, data) = writer.finish()?;
        let index = verify(&reference, &data)?;
        assert_eq!(index.blocks.len(), expected.len());
        assert_eq!(index.metrics["temp"], [0, 1]);
        assert_eq!(index.select("temp", 60_000, &[3, 5, 6]).count(), 0);
        assert_eq!(index.select("temp", 120_000, &[3, 6, 9]).count(), 1);
        assert_eq!(index.select("temp", 120_000, &[2, 3, 8]).count(), 0);
        let repacked = wire::encode(&index)?;
        let packed = &data[reference.offset as usize..data.len() - 56];
        assert_eq!(repacked, lz4_flex::decompress_size_prepended(packed)?);
        let invalid = wire::encode(&[2_u32, 2, 4].as_slice())?;
        assert!(wire::decode::<Postings>(&invalid).is_err());
        let mut scratch = vec![];
        for (block, expected) in index.blocks.iter().zip(expected) {
            let bytes = &data[block.offset as usize..(block.offset + block.size) as usize];
            let rows = decode_into::<&[u8]>(block, bytes, &mut scratch)?;
            assert_eq!(wire::encode(&rows)?, expected);
            assert_eq!(scratch, expected);
            let owned = decode_into::<Vec<u8>>(block, bytes, &mut vec![])?;
            assert_eq!(wire::encode(&owned)?, expected);
        }
        Ok(())
    }

    #[test]
    fn prop_bug37_index_accepts_lz4_worst_case_block_size() {
        use zm_core::prop;
        let max_pk = lz4_flex::block::get_maximum_output_size(MAX) as u64;
        let headroom = max_pk - MAX as u64;
        assert!(headroom > 0);
        let header = Header {
            format: 3,
            identity: crate::tenant::Identity {
                cluster: "test".into(),
                tenant: "101".parse().unwrap(),
                shard: 0,
                dictionary: 1,
            },
            tier: "t1".into(),
            policy: 1,
            binding: "cold".into(),
            binding_version: 1,
            generation: 1,
            upload: [3; 16],
            step: 60_000,
            first: 60_000,
            last: 60_000,
            contributions: false,
        };
        let hdr_end = 12 + bincode::serialized_size(&header).unwrap();
        let build_idx = |blk_size: u64| -> (Reference, Vec<u8>) {
            let idx = Index {
                header: header.clone(),
                blocks: vec![Block {
                    end: 60_000,
                    offset: hdr_end,
                    size: blk_size,
                    decoded: MAX as u64,
                    hash: [9; 32],
                    ids: Postings::Dense(0, 0),
                }],
                metrics: BTreeMap::from([("m".into(), vec![0])]),
            };
            let raw = wire::encode(&idx).unwrap();
            let packed = lz4_flex::block::compress_prepend_size(&raw);
            let offset = hdr_end + blk_size;
            let mut tail = packed.clone();
            tail.extend_from_slice(&offset.to_le_bytes());
            tail.extend_from_slice(&(packed.len() as u64).to_le_bytes());
            tail.extend_from_slice(&sha256(&packed));
            tail.extend_from_slice(FOOTER);
            let r = Reference {
                header: header.clone(),
                digest: [5; 32],
                index: sha256(&tail),
                offset,
                size: offset + tail.len() as u64,
            };
            (r, tail)
        };
        prop::check(
            "bug37_index_lz4_block_size_cap",
            64,
            |r| r.range_u64(1, headroom),
            |&extra| {
                prop::shrink_u64(extra)
                    .into_iter()
                    .filter(|&x| x >= 1)
                    .collect()
            },
            |&extra| -> Result<(), String> {
                let (r_ok, tail_ok) = build_idx(MAX as u64 + extra);
                index(&r_ok, &tail_ok).map_err(|e| {
                    format!("rejected valid LZ4 block size {}: {e}", MAX as u64 + extra)
                })?;
                let (r_bad, tail_bad) = build_idx(max_pk + 1 + (extra % 4096));
                if index(&r_bad, &tail_bad).is_ok() {
                    return Err("accepted block exceeding LZ4 max output size".into());
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_i14_zmo3_roundtrip_and_sha256_tamper_rejection() {
        use zm_core::prop;
        #[derive(Clone, Debug)]
        struct Case {
            target: usize,
            windows: Vec<Vec<(u32, String, Vec<u8>)>>,
            tamper_pos: usize,
            tamper_xor: u8,
        }
        prop::check(
            "i14_zmo3_roundtrip_tamper",
            64,
            |r| {
                let nw = 1 + r.next_usize(3);
                let mut windows = Vec::with_capacity(nw);
                for _ in 0..nw {
                    let ns = 1 + r.next_usize(10);
                    let mut ids = Vec::with_capacity(ns);
                    let mut cur = r.next_usize(4) as u32;
                    for _ in 0..ns {
                        ids.push(cur);
                        cur += if r.bool() {
                            1
                        } else {
                            1 + r.next_usize(4) as u32
                        };
                    }
                    let cols = ids
                        .into_iter()
                        .map(|id| {
                            let v = format!("v{}", r.next_usize(16));
                            let len = 1 + r.next_usize(48);
                            let payload: Vec<u8> = (0..len).map(|_| r.next_u32() as u8).collect();
                            (id, v, payload)
                        })
                        .collect();
                    windows.push(cols);
                }
                Case {
                    target: *r.choose(&[1, 64, 256, 4096, usize::MAX]),
                    windows,
                    tamper_pos: r.next_usize(1 << 20),
                    tamper_xor: 1 + r.next_usize(255) as u8,
                }
            },
            |c| {
                let mut out = Vec::new();
                if c.windows.len() > 1 {
                    let mut smaller = c.clone();
                    smaller.windows.pop();
                    out.push(smaller);
                }
                if c.windows[0].len() > 1 {
                    let mut smaller = c.clone();
                    smaller.windows[0].pop();
                    out.push(smaller);
                }
                out
            },
            |c| {
                let step = 60_000i64;
                let last = step * c.windows.len() as i64;
                let header = Header {
                    format: 3,
                    identity: crate::tenant::Identity {
                        cluster: "c".into(),
                        tenant: "101".parse().unwrap(),
                        shard: 0,
                        dictionary: 1,
                    },
                    tier: "t1".into(),
                    policy: 1,
                    binding: "cold".into(),
                    binding_version: 1,
                    generation: 1,
                    upload: [2; 16],
                    step,
                    first: step,
                    last,
                    contributions: false,
                };
                let mut bld = Builder::new(header, c.target).map_err(|e| e.to_string())?;
                let mut expect = BTreeMap::<(i64, u32), (Vec<u8>, Vec<u8>)>::new();
                for (wi, cols) in c.windows.iter().enumerate() {
                    let end = step * (wi as i64 + 1);
                    for (id, val, payload) in cols {
                        let mut key = Vec::new();
                        model::encode_key(
                            &mut [(model::NAME, "req"), ("h", val.as_str())],
                            &mut key,
                        )
                        .map_err(|e| e.to_string())?;
                        bld.add(
                            end,
                            Column {
                                id: *id,
                                key: key.as_slice(),
                                kind: MetricKind::Counter,
                                order: Order {
                                    ordinal: *id,
                                    ..Default::default()
                                },
                                data: payload.as_slice(),
                            },
                        )
                        .map_err(|e| e.to_string())?;
                        expect.insert((end, *id), (key, payload.clone()));
                    }
                }
                let (r, data) = bld.finish().map_err(|e| e.to_string())?;
                r.validate(&r.header.identity).map_err(|e| e.to_string())?;
                let idx = verify(&r, &data).map_err(|e| e.to_string())?;
                let mut got = BTreeMap::new();
                let mut scratch = Vec::new();
                for (wi, cols) in c.windows.iter().enumerate() {
                    let end = step * (wi as i64 + 1);
                    let query_ids: Vec<u32> = cols.iter().map(|(id, ..)| *id).collect();
                    for blk in idx.select("req", end, &query_ids) {
                        let sl = &data[blk.offset as usize..(blk.offset + blk.size) as usize];
                        for col in decode_into::<&[u8]>(blk, sl, &mut scratch)
                            .map_err(|e| e.to_string())?
                        {
                            got.insert((end, col.id), (col.key.to_vec(), col.data.to_vec()));
                        }
                    }
                }
                if got != expect {
                    return Err("ZMO3 roundtrip mismatch".into());
                }
                // Tamper one random byte and verify SHA-256 authentication rejects it everywhere.
                let mut bad = data.clone();
                let pos = c.tamper_pos % bad.len();
                bad[pos] ^= c.tamper_xor;
                if verify(&r, &bad).is_ok() {
                    return Err(format!("verify accepted tampered byte at {pos}"));
                }
                if (pos as u64) >= r.offset && index(&r, &bad[r.offset as usize..]).is_ok() {
                    return Err(format!("index accepted tampered byte at {pos}"));
                }
                for blk in &idx.blocks {
                    if (pos as u64) >= blk.offset && (pos as u64) < blk.offset + blk.size {
                        let sl = &bad[blk.offset as usize..(blk.offset + blk.size) as usize];
                        if decode_into::<&[u8]>(blk, sl, &mut scratch).is_ok() {
                            return Err(format!(
                                "decode_into accepted tampered block byte at {pos}"
                            ));
                        }
                    }
                }
                Ok(())
            },
        );
    }

    #[test]
    fn prop_i14_zmo4_describe_validate_and_tamper_rejection() {
        use crate::tenant::{Location, NodeResources, Policy, Quotas, TierStorage};
        use std::time::Duration;
        use zm_core::prop;
        let dir = tempfile::tempdir().unwrap();
        let policy = Policy {
            raw_storage: TierStorage {
                location: Location::Object,
                evict_after: Duration::ZERO,
            },
            ..Default::default()
        };
        let (_pool, _rec, cfg) = super::super::testutil::fs_fixture(
            dir.path(),
            "101",
            policy,
            Quotas::default(),
            NodeResources {
                minimum_free_mib: 0,
                ..Default::default()
            },
        );
        let b = cfg.archive.as_ref().unwrap();
        prop::check(
            "i14_zmo4_describe_validate_tamper",
            64,
            |r| {
                let idx_len = 20 + r.next_usize(128);
                let idx: Vec<u8> = (0..idx_len).map(|_| r.next_u32() as u8).collect();
                let nh = 1 + r.next_usize(6);
                let hashes: Vec<Hash> = (0..nh)
                    .map(|i| [i as u8 ^ (r.next_u32() as u8); 32])
                    .collect();
                let data_sz = 64 + r.range_u64(0, 65536);
                let mode = r.next_usize(3);
                (idx, hashes, data_sz, mode)
            },
            |(idx, hashes, data_sz, mode)| {
                let mut out = Vec::new();
                if hashes.len() > 1 {
                    let mut h = hashes.clone();
                    h.pop();
                    out.push((idx.clone(), h, *data_sz, *mode));
                }
                if idx.len() > 20 {
                    let mut i = idx.clone();
                    i.pop();
                    out.push((i, hashes.clone(), *data_sz, *mode));
                }
                out
            },
            |(idx, hashes, data_sz, mode)| {
                let size = *data_sz + idx.len() as u64;
                let hdr = Header::for_binding(b, 4, "raw", 1, 1, (1000, 2000), false);
                let mut sha = raw::start_hash(&hdr).map_err(|e| e.to_string())?;
                sha.update(idx);
                let digest: Hash = sha.finish().as_ref().try_into().unwrap();
                let part = Arc::new(
                    raw::describe(hdr, idx.clone(), hashes.clone(), size, digest)
                        .map_err(|e| e.to_string())?,
                );
                let meta = Part {
                    file: "seg-1.zms".into(),
                    level: 0,
                    late: false,
                    min: 1000,
                    max: 2000,
                    count: 10,
                    size,
                };
                let src = raw::Source::new(&cfg, part.clone()).map_err(|e| e.to_string())?;
                src.validate(&meta)
                    .map_err(|e| format!("valid zmo4 rejected: {e}"))?;
                let mut bad = (*part).clone();
                match mode {
                    0 => bad.index[0] ^= 1,
                    1 => bad.hashes[0][0] ^= 1,
                    _ => {
                        let mut r = (*bad.object).clone();
                        r.index[0] ^= 1;
                        bad.object = Arc::new(r);
                    }
                }
                let bad_src = raw::Source::new(&cfg, Arc::new(bad)).map_err(|e| e.to_string())?;
                if bad_src.validate(&meta).is_ok() {
                    return Err(format!("zmo4 validate accepted tampered mode={mode}"));
                }
                Ok(())
            },
        );
    }
}
