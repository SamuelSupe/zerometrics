//! Shared SHA-256, request/series ordering, and bounded bincode wire helpers
//! used across storage, tenancy, object tier, and cluster layers.
use crate::model::Metadata;
use anyhow::Result;
use bincode::Options;
use ring::digest::{Context, SHA256};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::File,
    io::Read,
    ops::Range,
    path::Path,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

pub type Digest = [u8; 32];
pub type Meta = BTreeMap<String, Metadata>;

#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Id(pub u64, pub u64);

impl Id {
    pub fn new() -> Self {
        static INSTANCE: OnceLock<u64> = OnceLock::new();
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(
            *INSTANCE.get_or_init(|| {
                let mut b = [0; 8];
                File::open("/dev/urandom")
                    .and_then(|mut f| f.read_exact(&mut b))
                    .expect("instance entropy");
                u64::from_le_bytes(b)
            }),
            NEXT.fetch_add(1, Relaxed),
        )
    }
    pub fn bytes(self) -> [u8; 16] {
        let mut b = [0; 16];
        b[..8].copy_from_slice(&self.0.to_le_bytes());
        b[8..].copy_from_slice(&self.1.to_le_bytes());
        b
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Order {
    pub received: i64,
    pub id: Id,
    pub ordinal: u32,
}

/// Stable cross-shard series order. Several dictionary additions in one
/// request share the arrival time and request ID, but ordinals are sparse.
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

    pub fn push(&mut self, order: Order) {
        let origin = (order.received, order.id);
        if self.origins.last() != Some(&origin) {
            self.origins.push(origin);
        }
        // There is at most one origin per u32 series ID.
        let group = u32::try_from(self.origins.len() - 1).expect("series ID limit");
        self.positions.push((group, order.ordinal));
    }

    fn expand(&self, (group, ordinal): (u32, u32)) -> Order {
        let (received, id) = self.origins[group as usize];
        Order {
            received,
            id,
            ordinal,
        }
    }

    pub fn get(&self, id: usize) -> Option<Order> {
        self.positions.get(id).map(|&p| self.expand(p))
    }

    // Only expand the frozen part of this block. Neither origin offsets
    // nor the allocation layout are persisted in the image.
    pub fn block(&self, range: Range<usize>) -> Vec<Order> {
        self.positions[range]
            .iter()
            .map(|&p| self.expand(p))
            .collect()
    }
}

impl FromIterator<Order> for Orders {
    fn from_iter<I: IntoIterator<Item = Order>>(rows: I) -> Self {
        let rows = rows.into_iter();
        let mut table = Self::with_capacity(rows.size_hint().0);
        for row in rows {
            table.push(row);
        }
        table
    }
}

pub mod buffer {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(bytes: &impl AsRef<[u8]>, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(bytes.as_ref())
    }
    pub fn deserialize<'de, D: Deserializer<'de>, B: From<&'de [u8]>>(d: D) -> Result<B, D::Error> {
        <&[u8]>::deserialize(d).map(B::from)
    }
}

/// CPU-dispatched SHA-256 using the same `ring` backend as mTLS.
pub fn sha256(bytes: &[u8]) -> Digest {
    ring::digest::digest(&SHA256, bytes)
        .as_ref()
        .try_into()
        .unwrap()
}

pub fn hex_name(d: &Digest) -> String {
    let mut s = String::with_capacity(64);
    for b in d {
        use std::fmt::Write;
        let _ = write!(s, "{b:02x}");
    }
    s
}

pub fn file_hash(path: &Path) -> Result<Digest> {
    let mut file = File::open(path)?;
    let mut hash = Context::new(&SHA256);
    let mut buf = [0u8; 64 << 10];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hash.update(&buf[..n]);
    }
    Ok(hash.finish().as_ref().try_into().unwrap())
}

pub fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>> {
    Ok(bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .serialize(v)?)
}

pub fn serialized_size<T: Serialize>(v: &T) -> Result<u64> {
    Ok(bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .serialized_size(v)?)
}

pub fn encode_into<T: Serialize>(out: &mut Vec<u8>, value: &T) -> Result<()> {
    out.clear();
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .serialize_into(out, value)?;
    Ok(())
}

pub fn decode<'de, T: Deserialize<'de>>(bytes: &'de [u8]) -> Result<T> {
    Ok(bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(bytes.len() as u64)
        .reject_trailing_bytes()
        .deserialize(bytes)?)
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
