//! An optional transport encoding for repeated scalar label sequences.
//! A reference is only a hint. The receiver reconstructs the exact original
//! chunk from its own live catalog and checks its digest before emitting the
//! same indexed command. No reference is ever needed to replay the WAL.
use super::{Chunk, Encoder, packed};
use crate::{
    catalog::Catalog,
    cluster::{routing, wire::Digest},
    model,
    tenant::TenantId,
};
use anyhow::{Result, ensure};
use hashbrown::{HashMap, HashSet};
use parking_lot::Mutex;
use std::collections::VecDeque;

// The first four bytes of an ordinary chunk are a valid input ordinal.
const MAGIC: &[u8; 8] = b"\xff\xff\xff\xffZML1";
const HEADER: usize = 8 + 32 + 32 + 8;
pub(in crate::cluster) const MISS: &str = "full scalar labels required";

pub(in crate::cluster) fn referenced(chunk: &Chunk) -> bool {
    chunk.payload.starts_with(MAGIC)
}

// The original ordinal, zero group tag, key length and entire canonical
// label set are part of the reference. Runs and structured data stay full.
fn layout(c: &Chunk, mut visit: impl FnMut(u32, &[u8])) -> Option<(Digest, i64)> {
    let mut data = c.payload.as_slice();
    if data.len() != c.logical as usize || data.len() > routing::MAX_GROUP {
        return None;
    }
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    hash.update(&c.tenant.get().to_le_bytes());
    hash.update(&c.dictionary.to_le_bytes());
    hash.update(&c.shard.to_le_bytes());
    let mut count = 0;
    let mut time = None;
    let mut last = None;
    while !data.is_empty() {
        let n = u16::from_le_bytes(data.get(8..10)?.try_into().ok()?) as usize;
        let labels = data.split_off(..10 + n)?;
        let ordinal = u32::from_le_bytes(labels[..4].try_into().ok()?);
        let point = data.split_off(..20)?;
        let ts = i64::from_le_bytes(point[..8].try_into().ok()?);
        if labels[4..8] != [0; 4]
            || point[16..] != [0; 4]
            || ordinal as usize >= model::MAX_POINTS
            || last.is_some_and(|v| v >= ordinal)
            || time.is_some_and(|v| v != ts)
            || count == *packed::LENGTHS.end()
        {
            return None;
        }
        hash.update(labels);
        visit(ordinal, &point[8..16]);
        last = Some(ordinal);
        time = Some(ts);
        count += 1;
    }
    if !packed::LENGTHS.contains(&count) {
        return None;
    }
    Some((hash.finish().as_ref().try_into().ok()?, time?))
}

#[derive(Default)]
pub(in crate::cluster) struct Seen(Mutex<HashSet<Digest>>);
impl Seen {
    pub(in crate::cluster) fn compact(&self, c: &Chunk) -> Option<Chunk> {
        let mut payload = vec![0; HEADER];
        let (key, ts) = layout(c, |_, bits| payload.extend_from_slice(bits))?;
        {
            let mut seen = self.0.lock();
            if seen.len() >= 131_072 {
                seen.clear();
            }
            if seen.insert(key) {
                return None;
            }
        }
        payload[..8].copy_from_slice(MAGIC);
        payload[8..40].copy_from_slice(&key);
        payload[40..72].copy_from_slice(&c.digest);
        payload[72..80].copy_from_slice(&ts.to_le_bytes());
        Some(Chunk {
            tenant: c.tenant,
            dictionary: c.dictionary,
            shard: c.shard,
            id: c.id,
            sequence: c.sequence,
            // Keep the logical size for the receiving queue and quotas.
            logical: c.logical,
            digest: routing::digest(c.tenant, c.dictionary, c.shard, c.id, c.sequence, &payload),
            payload,
        })
    }
}

type Key = (TenantId, u64, Digest);
struct Entry {
    logical: u32,
    coordinates: Box<[(u32, u32)]>,
}
impl Entry {
    fn cost(&self) -> usize {
        256 + size_of_val(self.coordinates.as_ref())
    }
}

#[derive(Default)]
pub(in crate::cluster) struct Cache {
    entries: HashMap<Key, Entry>,
    fifo: VecDeque<Key>,
    bytes: usize,
}

impl Cache {
    pub(in crate::cluster) fn clear(&mut self, tenant: TenantId) {
        self.fifo.retain(|key| key.0 != tenant);
        self.entries.retain(|key, _| key.0 != tenant);
        self.bytes = self.entries.values().map(Entry::cost).sum();
    }

    pub(in crate::cluster) fn encode(
        &mut self,
        instance: u64,
        c: &mut Chunk,
        cat: &Catalog,
        encoder: &mut Encoder,
        limit: usize,
    ) -> Result<bool> {
        if limit == 0 || cat.is_empty() {
            return encoder.encode(c, cat);
        }
        let mut ordinals = Vec::new();
        let shape = layout(c, |i, _| ordinals.push(i));
        if !encoder.encode(c, cat)? {
            return Ok(false);
        }
        let Some((key, _)) = shape else {
            return Ok(true);
        };
        let key = (c.tenant, instance, key);
        if self.entries.contains_key(&key) || ordinals.len() != encoder.coordinates.len() {
            return Ok(true);
        }
        let coordinates = ordinals
            .into_iter()
            .zip(encoder.coordinates.iter().map(|&(id, _)| id))
            .collect();
        let entry = Entry {
            logical: c.logical,
            coordinates,
        };
        if entry.cost() > limit {
            return Ok(true);
        }
        while self.bytes.saturating_add(entry.cost()) > limit {
            let Some(victim) = self.fifo.pop_front() else {
                break;
            };
            if let Some(old) = self.entries.remove(&victim) {
                self.bytes = self.bytes.saturating_sub(old.cost());
            }
        }
        self.bytes = self.bytes.saturating_add(entry.cost());
        self.fifo.push_back(key);
        self.entries.insert(key, entry);
        Ok(true)
    }

    pub(in crate::cluster) fn resolve(
        &self,
        instance: u64,
        c: &mut Chunk,
        cat: &Catalog,
        encoder: &mut Encoder,
    ) -> Result<bool> {
        let data = &c.payload;
        ensure!(
            referenced(c) && data.len() >= HEADER && routing::authentic(c),
            "invalid label reference"
        );
        let layout: Digest = data[8..40].try_into()?;
        let Some(entry) = self.entries.get(&(c.tenant, instance, layout)) else {
            return Ok(false);
        };
        ensure!(
            entry.logical == c.logical && data.len() == HEADER + 8 * entry.coordinates.len(),
            "inconsistent label reference"
        );
        let digest: Digest = data[40..72].try_into()?;
        let timestamp = i64::from_le_bytes(data[72..80].try_into()?);
        let mut full = Vec::with_capacity(entry.logical as usize);
        let mut next = None;
        let mut sequential = true;
        encoder.coordinates.clear();
        encoder.values.clear();
        for (&(ordinal, id), value) in entry
            .coordinates
            .iter()
            .zip(data[HEADER..].as_chunks::<8>().0)
        {
            ensure!((id as usize) < cat.len(), "retired label reference");
            let key = cat.key(id);
            full.extend_from_slice(&ordinal.to_le_bytes());
            full.extend_from_slice(&[0; 4]);
            full.extend_from_slice(&u16::try_from(key.len())?.to_le_bytes());
            full.extend_from_slice(&key);
            full.extend_from_slice(&timestamp.to_le_bytes());
            full.extend_from_slice(value);
            full.extend_from_slice(&[0; 4]);
            sequential &= next.is_none_or(|n| n == id);
            next = Some(id + 1);
            encoder.coordinates.push((id, timestamp));
            encoder.values.push(u64::from_le_bytes(*value));
        }
        ensure!(
            full.len() == c.logical as usize
                && routing::digest(c.tenant, c.dictionary, c.shard, c.id, c.sequence, &full)
                    == digest,
            "original sub-batch digest mismatch"
        );
        c.digest = digest;
        encoder.finish(c, sequential, timestamp);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::wire::Id;
    use crate::model::{Batch, NAME, SampleRef};

    #[test]
    fn label_cache_eviction_and_tenant_clear_keep_byte_budget_exact() -> Result<()> {
        let mut cat = Catalog::default();
        let mut batch = Batch::default();
        for i in 0..20 {
            let key = batch.key(&mut [(NAME, "cpu"), ("host", &format!("h{i}"))])?;
            cat.insert(key.hash, batch.key_bytes(key))?;
            batch.push(key, SampleRef::float(1_000, i as f64))?;
        }
        let mut cache = Cache::default();
        let mut encoder = Encoder::default();
        let t1: TenantId = "101".parse().unwrap();
        let t2: TenantId = "202".parse().unwrap();
        // Tiny budget forces FIFO eviction as distinct tenant/instance shapes enter.
        let entry_cost = 256 + 20 * size_of::<(u32, u32)>();
        let limit = entry_cost * 2;
        for (inst, tenant) in [(1, t1), (2, t1), (3, t2)] {
            let mut chunk = routing::partition(tenant, 1, &batch, 1, Id(inst, 1), 65536)?
                .pop()
                .unwrap();
            assert!(cache.encode(inst, &mut chunk, &cat, &mut encoder, limit)?);
            assert!(cache.bytes <= limit);
        }
        // First entry was evicted when third arrived.
        assert_eq!(cache.entries.len(), 2);
        cache.clear(t1);
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.bytes, entry_cost);
        // Oversized entry (limit smaller than 1 entry) does not panic or insert.
        let mut chunk = routing::partition(t1, 1, &batch, 1, Id(9, 1), 65536)?
            .pop()
            .unwrap();
        assert!(cache.encode(9, &mut chunk, &cat, &mut encoder, 1)?);
        assert_eq!(cache.entries.len(), 1);
        Ok(())
    }
}
