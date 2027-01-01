//! Private WAL encoding for scalar points plus streaming SHA-256 label-reference cache (Cliff #6).
use super::routing;
use super::wire::{Chunk, Digest};
use crate::catalog::Catalog;
use crate::model::{self, Batch};
use crate::{kernel, storage::packed, tenant::TenantId};
use anyhow::{Result, ensure};
use hashbrown::{HashMap, HashSet};
use parking_lot::Mutex;
use std::collections::VecDeque;

const SCATTER: u8 = 0;
const SEQUENTIAL: u8 = 1;
const PACKED: u8 = 2;
const MAGIC: &[u8; 8] = b"\xff\xff\xff\xffZML1";
const HEADER: usize = 80;
pub(in crate::cluster) const MISS: &str = "full scalar labels required";

pub(in crate::cluster) fn referenced(chunk: &Chunk) -> bool {
    chunk.payload.starts_with(MAGIC)
}
fn le32(b: &[u8]) -> u32 {
    u32::from_le_bytes(b[..4].try_into().unwrap())
}
fn le64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().unwrap())
}

#[derive(Default)]
pub struct Encoder {
    coordinates: Vec<(u32, i64)>,
    values: Vec<u64>,
}
impl Encoder {
    pub fn encode(&mut self, chunk: &mut Chunk, cat: &Catalog) -> Result<bool> {
        self.coordinates.clear();
        self.values.clear();
        let res = self.try_encode(chunk, cat);
        if self.values.capacity() > *packed::LENGTHS.end() {
            *self = Self::default();
        }
        res
    }
    fn try_encode(&mut self, chunk: &mut Chunk, cat: &Catalog) -> Result<bool> {
        let mut data = chunk.payload.as_slice();
        let bad = cat.is_empty()
            || data.is_empty()
            || data.len() != chunk.logical as usize
            || data.len() > routing::MAX_GROUP;
        if bad {
            return Ok(false);
        }
        let (mut prior, mut next, mut seq, mut ts0) = (None, None, true, 0);
        while !data.is_empty() {
            let Some((ord, _, key, ts, bits)) = routing::next_scalar(&mut data) else {
                return Ok(false);
            };
            if prior.is_some_and(|p| ord <= p) {
                return Ok(false);
            }
            let pred = next.filter(|&id| (id as usize) < cat.len() && cat.key_equals(id, key));
            let Some(id) = pred.or_else(|| cat.find(model::fingerprint(key), key)) else {
                return Ok(false);
            };
            if next.is_none() {
                ts0 = ts;
            } else {
                seq &= next == Some(id) && ts0 == ts;
            }
            (prior, next) = (Some(ord), Some(id + 1));
            self.coordinates.push((id, ts));
            self.values.push(le64(bits));
        }
        ensure!(routing::authentic(chunk), "sub-batch digest mismatch");
        self.finish(chunk, seq, ts0);
        Ok(true)
    }
    fn finish(&self, chunk: &mut Chunk, sequential: bool, timestamp: i64) {
        let out = &mut chunk.payload;
        out.clear();
        if sequential {
            out.push(SEQUENTIAL);
            out.extend_from_slice(&self.coordinates[0].0.to_le_bytes());
            out.extend_from_slice(&timestamp.to_le_bytes());
            if packed::LENGTHS.contains(&self.values.len())
                && let Some(w) = packed::Window::from_mask(kernel::variation(&self.values))
            {
                out[0] = PACKED;
                out.extend_from_slice(&(self.values.len() as u32).to_le_bytes());
                w.append(out, &self.values);
                return;
            }
            for bits in &self.values {
                out.extend_from_slice(&bits.to_le_bytes());
            }
        } else {
            out.push(SCATTER);
            for ((id, ts), bits) in self.coordinates.iter().zip(&self.values) {
                out.extend_from_slice(&id.to_le_bytes());
                out.extend_from_slice(&ts.to_le_bytes());
                out.extend_from_slice(&bits.to_le_bytes());
            }
        }
    }
}

pub fn decode(chunk: &Chunk, series: usize, out: &mut Batch) -> Result<()> {
    let data = chunk.payload.as_slice();
    let logical = chunk.logical as usize;
    ensure!(
        !data.is_empty() && logical <= routing::MAX_GROUP,
        "invalid indexed write"
    );
    let valid = |n: usize| n > 0 && n <= model::MAX_POINTS && n * 30 <= logical;
    match data[0] {
        SEQUENTIAL | PACKED if data.len() >= 13 => {
            let (start, ts) = (le32(&data[1..]), le64(&data[5..]) as i64);
            let run = if data[0] == PACKED {
                ensure!(data.len() >= 17, "short packed header");
                let n = le32(&data[13..]) as usize;
                ensure!(
                    valid(n) && start as usize + n <= series,
                    "invalid packed range"
                );
                let mut body = &data[17..];
                let values = packed::take(&mut body, n)?;
                ensure!(body.is_empty(), "trailing packed data");
                values
            } else {
                let (vals, tail) = data[13..].as_chunks::<8>();
                let ok =
                    tail.is_empty() && valid(vals.len()) && start as usize + vals.len() <= series;
                ensure!(ok, "invalid seq range");
                packed::Run::literal(vals)
            };
            kernel::indexed::expand(out, start, ts, run);
        }
        SCATTER => {
            let (pts, tail) = data[1..].as_chunks::<20>();
            let ok = tail.is_empty()
                && valid(pts.len())
                && pts.iter().all(|p| (le32(p) as usize) < series);
            ensure!(ok, "invalid scatter");
            out.replace_resolved(
                pts.iter()
                    .map(|p| (le32(p), le64(&p[4..]) as i64, le64(&p[12..]))),
            );
        }
        _ => anyhow::bail!("unknown indexed write"),
    }
    Ok(())
}

fn layout(c: &Chunk, mut visit: impl FnMut(u32, &[u8])) -> Option<(Digest, i64)> {
    let mut data = c.payload.as_slice();
    if data.len() != c.logical as usize || data.len() > routing::MAX_GROUP {
        return None;
    }
    let mut h = ring::digest::Context::new(&ring::digest::SHA256);
    h.update(&c.tenant.get().to_le_bytes());
    h.update(&c.dictionary.to_le_bytes());
    h.update(&c.shard.to_le_bytes());
    let (mut count, mut time, mut last) = (0, None, None);
    while !data.is_empty() {
        let (ord, labels, _, ts, bits) = routing::next_scalar(&mut data)?;
        if last.is_some_and(|v| v >= ord)
            || time.is_some_and(|v| v != ts)
            || count == *packed::LENGTHS.end()
        {
            return None;
        }
        h.update(labels);
        visit(ord, bits);
        (last, time, count) = (Some(ord), Some(ts), count + 1);
    }
    let ok = packed::LENGTHS.contains(&count);
    ok.then(|| Some((h.finish().as_ref().try_into().ok()?, time?)))
        .flatten()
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
        let digest = routing::digest(c.tenant, c.dictionary, c.shard, c.id, c.sequence, &payload);
        Some(Chunk {
            digest,
            payload,
            ..*c
        })
    }
}

type Key = (TenantId, u64, Digest);
struct Entry(u32, Box<[(u32, u32)]>);
impl Entry {
    fn cost(&self) -> usize {
        256 + size_of_val(self.1.as_ref())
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
        self.fifo.retain(|k| k.0 != tenant);
        self.entries.retain(|k, _| k.0 != tenant);
        self.bytes = self.entries.values().map(Entry::cost).sum();
    }
    pub(in crate::cluster) fn encode(
        &mut self,
        inst: u64,
        c: &mut Chunk,
        cat: &Catalog,
        enc: &mut Encoder,
        lim: usize,
    ) -> Result<bool> {
        if lim == 0 || cat.is_empty() {
            return enc.encode(c, cat);
        }
        let mut ords = Vec::new();
        let shape = layout(c, |i, _| ords.push(i));
        if !enc.encode(c, cat)? {
            return Ok(false);
        }
        let Some((key, _)) = shape else {
            return Ok(true);
        };
        let key = (c.tenant, inst, key);
        if self.entries.contains_key(&key) || ords.len() != enc.coordinates.len() {
            return Ok(true);
        }
        let coords = ords
            .into_iter()
            .zip(enc.coordinates.iter().map(|&(id, _)| id))
            .collect();
        let entry = Entry(c.logical, coords);
        if entry.cost() > lim {
            return Ok(true);
        }
        while self.bytes.saturating_add(entry.cost()) > lim {
            let Some(v) = self.fifo.pop_front() else {
                break;
            };
            if let Some(old) = self.entries.remove(&v) {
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
        inst: u64,
        c: &mut Chunk,
        cat: &Catalog,
        enc: &mut Encoder,
    ) -> Result<bool> {
        let data = &c.payload;
        let ok = referenced(c) && data.len() >= HEADER && routing::authentic(c);
        ensure!(ok, "invalid label reference");
        let Some(entry) = self.entries.get(&(c.tenant, inst, data[8..40].try_into()?)) else {
            return Ok(false);
        };
        let ok = entry.0 == c.logical && data.len() == HEADER + 8 * entry.1.len();
        ensure!(ok, "inconsistent label ref");
        let (digest, ts): (Digest, i64) = (data[40..72].try_into()?, le64(&data[72..]) as i64);
        let ts_bytes = ts.to_le_bytes();
        let mut h = routing::digest_header(c.tenant, c.dictionary, c.shard, c.id, c.sequence);
        let (mut logical, mut next, mut seq) = (0usize, None, true);
        enc.coordinates.clear();
        enc.values.clear();
        for (&(ord, id), val) in entry.1.iter().zip(data[HEADER..].as_chunks::<8>().0) {
            ensure!((id as usize) < cat.len(), "retired label reference");
            let key = cat.key(id);
            let (mut hdr, mut pt) = ([0u8; 10], [0u8; 20]);
            hdr[..4].copy_from_slice(&ord.to_le_bytes());
            hdr[8..10].copy_from_slice(&u16::try_from(key.len())?.to_le_bytes());
            pt[..8].copy_from_slice(&ts_bytes);
            pt[8..16].copy_from_slice(val);
            h.update(&hdr);
            h.update(&key);
            h.update(&pt);
            logical += 30 + key.len();
            seq &= next.is_none_or(|n| n == id);
            next = Some(id + 1);
            enc.coordinates.push((id, ts));
            enc.values.push(u64::from_le_bytes(*val));
        }
        let ok = logical == c.logical as usize && h.finish().as_ref() == digest.as_slice();
        ensure!(ok, "original digest mismatch");
        c.digest = digest;
        enc.finish(c, seq, ts);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{
        routing,
        wire::{self, Id},
    };
    use crate::model::{NAME, SampleRef};

    #[test]
    fn label_references_preserve_exact_commands_and_cannot_cross_catalogs() -> Result<()> {
        let mut cat = Catalog::default();
        let mut input = Batch::default();
        for i in 0..130 {
            let key = input.key(&mut [(NAME, "sample"), ("host", &i.to_string())])?;
            cat.insert(key.hash, input.key_bytes(key))?;
            input.push(
                key,
                SampleRef {
                    ts: -7,
                    bits: (i as u64).wrapping_mul(kernel::STALE_BITS),
                    detail: &[],
                },
            )?;
        }
        let mut labels = Cache::default();
        let mut encoder = Encoder::default();
        let sender = Seen::default();
        for reverse in [false, true] {
            if reverse {
                input.points.reverse();
            }
            let route = |batch: &Batch, id| {
                routing::partition("101".parse().unwrap(), 1, batch, 1, Id(id, 2), 65536)
            };
            let mut warm = route(&input, 10)?.pop().unwrap();
            assert!(sender.compact(&warm).is_none());
            assert!(labels.encode(1, &mut warm, &cat, &mut encoder, 1 << 20)?);
            for point in &mut input.points {
                point.ts += 1;
                point.bits ^= 1 << 63;
            }
            let mut full = route(&input, 11)?.pop().unwrap();
            let mut compact = sender.compact(&full).unwrap();
            assert!(compact.payload.len() < full.payload.len());
            assert!(!labels.resolve(2, &mut compact, &cat, &mut encoder)?);
            let mut altered = compact.clone();
            *altered.payload.last_mut().unwrap() ^= 1;
            altered.digest = routing::digest(
                altered.tenant,
                altered.dictionary,
                altered.shard,
                altered.id,
                altered.sequence,
                &altered.payload,
            );
            assert!(labels.resolve(1, &mut altered, &cat, &mut encoder).is_err());
            labels.clear("202".parse().unwrap());
            let mut after_purge = compact.clone();
            assert!(labels.resolve(1, &mut compact, &cat, &mut encoder)?);
            labels.clear(full.tenant);
            assert!(!labels.resolve(1, &mut after_purge, &cat, &mut encoder)?);
            assert!(encoder.encode(&mut full, &cat)?);
            assert_eq!(wire::encode(&compact)?, wire::encode(&full)?);
        }
        input.points[0].ts -= 1;
        let frame = routing::partition("101".parse().unwrap(), 1, &input, 1, Id(12, 2), 65536)?
            .pop()
            .unwrap();
        assert!(sender.compact(&frame).is_none());
        Ok(())
    }

    #[test]
    fn packed_runs_bind_first_id_count_timestamp_and_exact_value_bits() -> Result<()> {
        let mut restored = Batch::default();
        for mask in [
            0,
            0x00ff_ffff,
            0x00ff_ffff_ffff_0000,
            0xffff_ffff_ffff_0000,
            u64::MAX,
        ] {
            let mut cat = Catalog::default();
            let mut input = Batch::default();
            for id in 0..263u64 {
                let k = input.key(&mut [(NAME, "packed"), ("host", &id.to_string())])?;
                cat.insert(k.hash, input.key_bytes(k))?;
                if id >= 5 {
                    let bits =
                        kernel::STALE_BITS ^ ((id - 5).wrapping_mul(0x1b34_acd0_a17f_7293) & mask);
                    input.push(
                        k,
                        SampleRef {
                            ts: -7,
                            bits,
                            detail: &[],
                        },
                    )?;
                }
            }
            let mut chunk =
                routing::partition("101".parse().unwrap(), 1, &input, 1, Id(1, 2), 65536)?
                    .pop()
                    .unwrap();
            assert!(Encoder::default().encode(&mut chunk, &cat)?);
            if mask != u64::MAX {
                assert!(chunk.payload.len() < input.len() * 8);
            }
            decode(&chunk, cat.len(), &mut restored)?;
            assert_eq!(restored.len(), input.len());
            for (i, (a, b)) in input.points.iter().zip(&restored.points).enumerate() {
                assert_eq!(b.key.resolved(), Some((i + 5) as u32));
                assert_eq!(input.sample(a), restored.sample(b));
            }
            assert!(decode(&chunk, cat.len() - 1, &mut restored).is_err());
            chunk.payload.push(0);
            assert!(decode(&chunk, cat.len(), &mut restored).is_err());
            chunk.payload.truncate(16);
            assert!(decode(&chunk, cat.len(), &mut restored).is_err());
        }
        Ok(())
    }

    #[test]
    fn reused_decoder_matches_every_xor_window_and_literal_tail() -> Result<()> {
        let mut restored = Batch::default();
        let mut chunk = Chunk {
            tenant: "101".parse().unwrap(),
            dictionary: 1,
            shard: 0,
            id: Id(1, 2),
            sequence: 0,
            logical: 0,
            digest: [0; 32],
            payload: vec![],
        };
        for width in [0, 1, 2, 3, 4, 5, 6, 8] {
            for offset in 0..=if width == 0 { 0 } else { 8 - width } {
                for n in [4096usize, 16, 17, 80, 81, 99, 100, 101, 199, 200, 201, 355] {
                    let start = if n % 2 == 0 { 17u32 } else { 0 };
                    let ts = if start == 0 { i64::MIN } else { i64::MAX };
                    chunk.tenant = if start == 0 { "202" } else { "101" }.parse().unwrap();
                    chunk.logical = (n * 30) as u32;
                    let data = &mut chunk.payload;
                    data.clear();
                    data.push(if width == 8 { SEQUENTIAL } else { PACKED });
                    data.extend_from_slice(&start.to_le_bytes());
                    data.extend_from_slice(&ts.to_le_bytes());
                    if width != 8 {
                        data.extend_from_slice(&(n as u32).to_le_bytes());
                        data.push((offset * 16 + width) as u8);
                    }
                    let first = kernel::STALE_BITS ^ start as u64;
                    data.extend_from_slice(&first.to_le_bytes());
                    let mut expected = vec![first];
                    for i in 1..n {
                        let word = (i as u64).wrapping_mul(0xb512_63c8_96ae_8b23);
                        data.extend_from_slice(&word.to_le_bytes()[..width]);
                        let mut delta = [0; 8];
                        delta[offset..offset + width].copy_from_slice(&word.to_le_bytes()[..width]);
                        expected.push(if width == 8 {
                            word
                        } else {
                            first ^ u64::from_le_bytes(delta)
                        });
                    }
                    let end = start as usize + n;
                    decode(&chunk, end, &mut restored)?;
                    assert_eq!(restored.len(), n);
                    for (i, (row, bits)) in restored.points.iter().zip(expected).enumerate() {
                        assert!(row.plain_at(start + i as u32, ts));
                        assert_eq!(
                            restored.sample(row).bits,
                            bits,
                            "width={width} offset={offset} i={i}"
                        );
                    }
                    chunk.payload.pop();
                    assert!(decode(&chunk, end, &mut restored).is_err());
                    assert_eq!(restored.len(), n);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn exact_dictionary_and_all_float_bits_survive_the_log() {
        let mut cat = Catalog::default();
        let mut input = Batch::default();
        let samples = [0, 1 << 63, 0x7ff0000000000002, 0xfff8000000001234, u64::MAX];
        for (i, bits) in samples.into_iter().enumerate() {
            let key = input
                .key(&mut [(NAME, "m"), ("host", &i.to_string())])
                .unwrap();
            let bytes = input.key_bytes(key);
            cat.insert(key.hash, bytes).unwrap();
            input
                .push(
                    key,
                    SampleRef {
                        ts: -12,
                        bits,
                        detail: &[],
                    },
                )
                .unwrap();
        }
        let mut restored = Batch::default();
        for reversed in [false, true] {
            if reversed {
                input.points.reverse();
                input.points.truncate(3);
                input.points[0].ts = i64::MAX;
            }
            let mut chunk =
                routing::partition("101".parse().unwrap(), 1, &input, 1, Id(1, 2), 65536)
                    .unwrap()
                    .pop()
                    .unwrap();
            let mut encoder = Encoder::default();
            let mut original: Chunk = wire::decode(&wire::encode(&chunk).unwrap()).unwrap();
            let mut wrong = original.clone();
            wrong.tenant = "202".parse().unwrap();
            assert!(encoder.encode(&mut wrong, &cat).is_err());
            wrong = original.clone();
            wrong.dictionary += 1;
            assert!(encoder.encode(&mut wrong, &cat).is_err());
            assert!(!encoder.encode(&mut original, &Catalog::default()).unwrap());
            assert_eq!(original.payload, chunk.payload);
            chunk.digest[0] ^= 1;
            assert!(encoder.encode(&mut chunk, &cat).is_err());
            assert_eq!(original.payload, chunk.payload);
            chunk = original;
            assert!(encoder.encode(&mut chunk, &cat).unwrap());
            assert!(decode(&chunk, cat.len() - 1, &mut restored).is_err());
            decode(&chunk, cat.len(), &mut restored).unwrap();
            assert_eq!(restored.len(), input.len());
            for (a, b) in input.points.iter().zip(&restored.points) {
                assert_eq!(
                    input.key_bytes(a.key),
                    cat.key(b.key.resolved().unwrap()).as_slice()
                );
                assert_eq!(input.sample(a), restored.sample(b));
            }
            chunk.payload.pop();
            assert!(decode(&chunk, cat.len(), &mut restored).is_err());
        }
    }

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
        let entry_cost = 256 + 20 * size_of::<(u32, u32)>();
        let limit = entry_cost * 2;
        for (inst, tenant) in [(1, t1), (2, t1), (3, t2)] {
            let mut chunk = routing::partition(tenant, 1, &batch, 1, Id(inst, 1), 65536)?
                .pop()
                .unwrap();
            assert!(cache.encode(inst, &mut chunk, &cat, &mut encoder, limit)?);
            assert!(cache.bytes <= limit);
        }
        assert_eq!(cache.entries.len(), 2);
        cache.clear(t1);
        assert_eq!(cache.entries.len(), 1);
        assert_eq!(cache.bytes, entry_cost);
        let mut chunk = routing::partition(t1, 1, &batch, 1, Id(9, 1), 65536)?
            .pop()
            .unwrap();
        assert!(cache.encode(9, &mut chunk, &cat, &mut encoder, 1)?);
        assert_eq!(cache.entries.len(), 1);
        Ok(())
    }
}
