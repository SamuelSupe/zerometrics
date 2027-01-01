//! Shared SHA-256, request/series ordering, and bounded bincode wire helpers.
use crate::model::Metadata;
use anyhow::Result;
use bincode::Options;
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use std::sync::{
    OnceLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::{collections::BTreeMap, fs::File, io::Read, ops::Range, path::Path};

pub type Digest = [u8; 32];
pub type Meta = BTreeMap<String, Metadata>;

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Id(pub u64, pub u64);
impl Id {
    pub fn new() -> Self {
        static INST: OnceLock<u64> = OnceLock::new();
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let inst = *INST.get_or_init(|| {
            let mut b = [0; 8];
            File::open("/dev/urandom")
                .and_then(|mut f| f.read_exact(&mut b))
                .expect("entropy");
            u64::from_le_bytes(b)
        });
        Self(inst, NEXT.fetch_add(1, Relaxed))
    }
    pub fn bytes(self) -> [u8; 16] {
        (u128::from(self.0) | (u128::from(self.1) << 64)).to_le_bytes()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Order {
    pub received: i64,
    pub id: Id,
    pub ordinal: u32,
}

#[derive(Clone, Default)]
pub struct Orders {
    origins: Vec<(i64, Id)>,
    positions: Vec<(u32, u32)>,
}
impl Orders {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            positions: Vec::with_capacity(n),
            ..Self::default()
        }
    }
    pub fn len(&self) -> usize {
        self.positions.len()
    }
    pub fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }
    pub fn push(&mut self, o: Order) {
        let org = (o.received, o.id);
        if self.origins.last() != Some(&org) {
            self.origins.push(org);
        }
        let g = u32::try_from(self.origins.len() - 1).expect("series ID limit");
        self.positions.push((g, o.ordinal));
    }
    fn expand(&self, (g, ordinal): (u32, u32)) -> Order {
        let (received, id) = self.origins[g as usize];
        Order {
            received,
            id,
            ordinal,
        }
    }
    pub fn get(&self, id: usize) -> Option<Order> {
        self.positions.get(id).map(|&p| self.expand(p))
    }
    pub fn block(&self, range: Range<usize>) -> Vec<Order> {
        self.positions[range]
            .iter()
            .map(|&p| self.expand(p))
            .collect()
    }
}
impl FromIterator<Order> for Orders {
    fn from_iter<I: IntoIterator<Item = Order>>(rows: I) -> Self {
        let it = rows.into_iter();
        let mut t = Self::with_capacity(it.size_hint().0);
        it.for_each(|r| t.push(r));
        t
    }
}

pub mod buffer {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(b: &impl AsRef<[u8]>, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(b.as_ref())
    }
    pub fn deserialize<'de, D: Deserializer<'de>, B: From<&'de [u8]>>(d: D) -> Result<B, D::Error> {
        <&[u8]>::deserialize(d).map(B::from)
    }
}

pub fn sha256(bytes: &[u8]) -> Digest {
    ring::digest::digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .unwrap()
}
pub fn hex_name(d: &Digest) -> String {
    d.iter().map(|b| format!("{b:02x}")).collect()
}
pub fn file_hash(path: &Path) -> Result<Digest> {
    let (mut f, mut h, mut buf) = (File::open(path)?, Context::new(&SHA256), [0u8; 64 << 10]);
    while let n @ 1.. = f.read(&mut buf)? {
        h.update(&buf[..n]);
    }
    Ok(h.finish().as_ref().try_into().unwrap())
}

fn opts() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding()
}
pub fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    Ok(opts().serialize(v)?)
}
pub fn serialized_size<T: Serialize>(v: &T) -> Result<u64> {
    Ok(opts().serialized_size(v)?)
}
pub fn encode_into<T: Serialize>(out: &mut Vec<u8>, v: &T) -> Result<()> {
    out.clear();
    Ok(opts().serialize_into(out, v)?)
}
pub fn decode<'de, T: Deserialize<'de>>(b: &'de [u8]) -> Result<T> {
    Ok(opts()
        .with_limit(b.len() as u64)
        .reject_trailing_bytes()
        .deserialize(b)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frozen_order_block_and_point_lookups_keep_every_tie_breaker() {
        let mut rows = Vec::new();
        for (received, id) in [(1, Id(2, 3)), (1, Id(2, 4)), (2, Id(2, 4)), (1, Id(2, 3))] {
            for ordinal in [u32::MAX, 0, 127, 11] {
                rows.push(Order {
                    received,
                    id,
                    ordinal,
                });
            }
        }
        let mut table: Orders = rows[..11].iter().copied().collect();
        let cut = table.len();
        for &row in &rows[cut..] {
            table.push(row);
        }
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(table.get(i), Some(*row));
        }
        assert_eq!(table.get(rows.len()), None);
        let encoded = encode(&table.block(2..cut)).unwrap();
        assert_eq!(encoded, encode(&&rows[2..cut]).unwrap());
        assert_eq!(&decode::<Vec<Order>>(&encoded).unwrap(), &rows[2..cut]);
    }
}
