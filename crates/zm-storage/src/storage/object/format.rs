//! ZMO3 keeps the normal time/XOR/histogram column encoding. Each LZ4
//! block is independently authenticated and carries the complete labels
//! and stable order needed to rebuild a dictionary in another tenant.
use super::{Hash, Header, Reference};
use crate::{
    codec::{self as wire, Order, Orders, sha256},
    model::{self, MetricKind, Point},
    storage::{
        Snapshot, codec,
        rollup::Window,
        segment::{Cursor, Segment},
    },
};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

const MAGIC: &[u8; 8] = b"ZMOBJ003";
const FOOTER: &[u8; 8] = b"ZMIDX003";
const MAX: usize = 256 << 20;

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

/// ZMO3 always stores an ordered Vec<u32>. Dense blocks only need their
/// endpoints once the full list has been validated. Never infer density from
/// the endpoints alone: a missing ID and a duplicate can cancel each other.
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
        let (first, last) = (ids[0], ids[ids.len() - 1]);
        Ok(if (last - first) as usize == ids.len() - 1 {
            Self::Dense(first, last)
        } else {
            Self::List(ids)
        })
    }
}

impl Serialize for Postings {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Dense(first, last) => s.collect_seq(*first..=*last),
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
    // Sorted IDs are the intersection with the tenant's inverted postings.
    pub ids: Postings,
}
impl Block {
    pub fn matches(&self, ids: &[u32]) -> bool {
        let list = match &self.ids {
            Postings::Dense(first, last) => {
                return ids
                    .get(ids.partition_point(|id| id < first))
                    .is_some_and(|id| id <= last);
            }
            Postings::List(list) => list,
        };
        let first = list[0];
        let last = *list.last().unwrap();
        let start = ids.partition_point(|&id| id < first);
        let end = start + ids[start..].partition_point(|&id| id <= last);
        crate::kernel::postings::overlaps(list, &ids[start..end])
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
        let mut bytes = size_of::<Self>() + self.blocks.capacity() * size_of::<Block>();
        for block in &self.blocks {
            if let Postings::List(ids) = &block.ids {
                bytes += ids.capacity() * size_of::<u32>();
            }
        }
        for (key, indices) in &self.metrics {
            bytes += 128 + key.capacity() + indices.capacity() * size_of::<u32>();
        }
        let h = &self.header;
        (bytes + h.identity.cluster.capacity() + h.binding.capacity() + h.tier.capacity()) as u64
    }

    pub fn select<'a>(
        &'a self,
        metric: &str,
        end: i64,
        ids: &'a [u32],
    ) -> impl Iterator<Item = &'a Block> {
        self.metrics
            .get(metric)
            .into_iter()
            .flatten()
            .map(|&i| &self.blocks[i as usize])
            .filter(move |block| block.end == end && block.matches(ids))
    }
}
pub(super) struct Builder {
    data: Vec<u8>,
    index: Index,
    target: usize,
    ids: Vec<u32>,
    plain: Vec<u8>,
    size: usize,
    end: i64,
}
impl Builder {
    pub fn new(header: Header, target: usize) -> Result<Self> {
        let mut data = MAGIC.to_vec();
        let raw = wire::encode(&header)?;
        data.extend_from_slice(&u32::try_from(raw.len())?.to_le_bytes());
        data.extend_from_slice(&raw);
        Ok(Self {
            data,
            index: Index {
                header,
                blocks: vec![],
                metrics: Default::default(),
            },
            target,
            ids: vec![],
            plain: vec![0; 8],
            size: 0,
            end: i64::MIN,
        })
    }
    pub fn add(&mut self, end: i64, col: Column) -> Result<()> {
        self.begin(end, col.id)?;
        self.append(col)
    }
    // Flush before borrowing the catalog. Compression must not hold up
    // registration of a new series.
    fn begin(&mut self, end: i64, id: u32) -> Result<()> {
        if self.end != end
            || self.ids.last().is_some_and(|&last| last >= id)
            || self.size >= self.target
        {
            self.flush()?;
        }
        self.end = end;
        Ok(())
    }
    fn append<B: AsRef<[u8]>>(&mut self, col: Column<B>) -> Result<()> {
        let n = u32::try_from(self.index.blocks.len())?;
        let name = model::label(col.key.as_ref(), model::NAME);
        if let Some(list) = self.index.metrics.get_mut(name) {
            if list.last() != Some(&n) {
                list.push(n);
            }
        } else {
            self.index.metrics.insert(name.to_owned(), vec![n]);
        }
        self.ids.push(col.id);
        self.size += col.key.as_ref().len() + col.data.as_ref().len() + 64;
        bincode::serialize_into(&mut self.plain, &col)?;
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        if self.ids.is_empty() {
            return Ok(());
        }
        // Preserve ZMO3's fixed-width bincode Vec<Column> layout while
        // streaming borrowed columns directly into one reusable block.
        self.plain[..8].copy_from_slice(&(self.ids.len() as u64).to_le_bytes());
        ensure!(self.plain.len() <= MAX, "archive block exceeds limit");
        let bytes = lz4_flex::block::compress(&self.plain);
        self.index.blocks.push(Block {
            end: self.end,
            ids: Postings::List(std::mem::take(&mut self.ids)),
            offset: self.data.len() as u64,
            size: bytes.len() as u64,
            decoded: self.plain.len() as u64,
            hash: sha256(&bytes),
        });
        self.data.extend_from_slice(&bytes);
        self.plain.truncate(8);
        self.size = 0;
        Ok(())
    }
    pub fn finish(mut self) -> Result<(Reference, Vec<u8>)> {
        self.flush()?;
        let offset = self.data.len() as u64;
        let bytes = wire::encode(&self.index)?;
        ensure!(bytes.len() <= MAX, "archive index exceeds limit");
        let index = lz4_flex::block::compress_prepend_size(&bytes);
        self.data.extend_from_slice(&index);
        self.data.extend_from_slice(&offset.to_le_bytes());
        self.data
            .extend_from_slice(&(index.len() as u64).to_le_bytes());
        self.data.extend_from_slice(&sha256(&index));
        self.data.extend_from_slice(FOOTER);
        let header = self.index.header;
        let r = Reference {
            header,
            index: sha256(&self.data[offset as usize..]),
            digest: sha256(&self.data),
            offset,
            size: self.data.len() as u64,
        };
        r.validate(&r.header.identity)?;
        Ok((r, self.data))
    }
}

pub(super) fn pack(
    snapshot: &Snapshot,
    header: Header,
    windows: &[(i64, Arc<Window>)],
    orders: Option<&RwLock<Orders>>,
    target: usize,
) -> Result<(Reference, Vec<u8>)> {
    let mut writer = Builder::new(header, target)?;
    let mut points = vec![];
    let mut words = vec![];
    let mut data = Vec::new();
    for (end, w) in windows {
        for p in &w.parts {
            let file = Segment::open(&w.dir, p.clone())?;
            let mut cursor = Cursor::new(&file)?;
            while let Some(id) = cursor.id() {
                points.clear();
                cursor.take(&mut points)?;
                let order = if let Some(o) = orders {
                    o.read().get(id as usize).context("missing source order")?
                } else {
                    Order {
                        ordinal: id,
                        ..Order::default()
                    }
                };
                data.clear();
                let row: smallvec::SmallVec<[_; 16]> = points.iter().map(Point::as_ref).collect();
                codec::encode(&row, &mut data, &mut words)?;
                writer.begin(*end, id)?;
                let catalog = snapshot.core.catalog.read();
                let key = catalog.key(id);
                let kind = snapshot
                    .state
                    .metadata
                    .get(model::label(&key, model::NAME))
                    .map(|m| m.kind)
                    .unwrap_or_default();
                writer.append(Column {
                    id,
                    key: key.as_slice(),
                    kind,
                    order,
                    data: data.as_slice(),
                })?;
            }
        }
    }
    writer.finish()
}
pub(super) fn index(r: &Reference, data: &[u8]) -> Result<Index> {
    ensure!(
        data.len() >= 60 && (data.len() as u64) == r.size - r.offset && sha256(data) == r.index,
        "archive index digest mismatch"
    );
    let (packed, footer) = data.split_at(data.len() - 56);
    ensure!(
        &footer[48..] == FOOTER
            && u64::from_le_bytes(footer[..8].try_into()?) == r.offset
            && u64::from_le_bytes(footer[8..16].try_into()?) == packed.len() as u64
            && sha256(packed) == footer[16..48]
            && u32::from_le_bytes(packed[..4].try_into()?) as usize <= MAX,
        "invalid archive footer"
    );
    let index: Index = wire::decode(&lz4_flex::block::decompress_size_prepended(packed)?)?;
    ensure!(index.header == r.header, "archive scope mismatch");
    let mut next = 12 + bincode::serialized_size(&index.header)?;
    for block in &index.blocks {
        ensure!(
            block.offset == next
                && block.size > 0
                && block.size <= MAX as u64
                && block.decoded <= MAX as u64
                && block.end >= r.header.first
                && block.end <= r.header.last
                && block.end.rem_euclid(r.header.step) == 0,
            "invalid archive extent"
        );
        next = next
            .checked_add(block.size)
            .context("archive length overflow")?;
    }
    ensure!(
        next == r.offset
            && index
                .metrics
                .values()
                .all(|ids| ids.iter().all(|&i| (i as usize) < index.blocks.len())
                    && ids.windows(2).all(|p| p[0] < p[1])),
        "invalid archive postings"
    );
    Ok(index)
}
pub(super) fn decode(block: &Block, bytes: &[u8]) -> Result<Vec<Column>> {
    decode_into(block, bytes, &mut Vec::new())
}

pub(super) fn decode_into<'a, B: From<&'a [u8]> + AsRef<[u8]>>(
    block: &Block,
    bytes: &[u8],
    plain: &'a mut Vec<u8>,
) -> Result<Vec<Column<B>>> {
    ensure!(
        bytes.len() as u64 == block.size && sha256(bytes) == block.hash,
        "archive data digest mismatch"
    );
    ensure!(block.decoded <= MAX as u64, "oversized archive block");
    plain.resize(block.decoded as usize, 0);
    ensure!(
        lz4_flex::block::decompress_into(bytes, plain)? == plain.len(),
        "archive decoded length mismatch"
    );
    let columns: Vec<Column<B>> = wire::decode(plain)?;
    let ids = columns.iter().map(|c| c.id);
    ensure!(
        match &block.ids {
            Postings::Dense(first, last) => ids.eq(*first..=*last),
            Postings::List(list) => ids.eq(list.iter().copied()),
        },
        "archive postings mismatch"
    );
    for c in &columns {
        model::check_key(c.key.as_ref())?;
    }
    Ok(columns)
}
pub(super) fn verify(r: &Reference, data: &[u8]) -> Result<Index> {
    ensure!(
        data.len() as u64 == r.size
            && data.starts_with(MAGIC)
            && data.len() >= 12
            && sha256(data) == r.digest,
        "object digest mismatch"
    );
    let len = u32::from_le_bytes(data[8..12].try_into()?) as usize;
    let header: Header = wire::decode(data.get(12..12 + len).context("truncated object header")?)?;
    ensure!(header == r.header, "wrong object header");
    let idx = index(
        r,
        data.get(r.offset as usize..)
            .context("missing object index")?,
    )?;
    for block in &idx.blocks {
        let bytes = &data[block.offset as usize..(block.offset + block.size) as usize];
        ensure!(sha256(bytes) == block.hash, "invalid object block");
    }
    Ok(idx)
}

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
            writer.begin(end, id)?;
            writer.append(Column {
                id,
                key: key.as_slice(),
                kind: MetricKind::Gauge,
                order,
                data: data.as_slice(),
            })?;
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
        assert_eq!(wire::encode(&decode(block, bytes)?)?, expected);
    }
    Ok(())
}
