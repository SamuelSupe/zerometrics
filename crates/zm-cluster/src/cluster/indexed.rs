//! Private WAL encoding for scalar points in an already published dictionary.
//! An insert endpoint never supplies IDs. The dictionary is append-only and
//! snapshots keep its order, so a committed prefix binds each ID to this volume.
use super::wire::Chunk;
use crate::{
    catalog::Catalog,
    kernel,
    model::{self, Batch},
    storage::packed,
};
use anyhow::{Result, ensure};

pub(super) mod labels;

const SCATTER: u8 = 0;
const SEQUENTIAL: u8 = 1;
const PACKED: u8 = 2;

// A local worker processes writes serially. Reuse the workspace across
// shards without keeping any borrowed key or catalog across calls.
#[derive(Default)]
pub struct Encoder {
    coordinates: Vec<(u32, i64)>,
    values: Vec<u64>,
}

impl Encoder {
    /// Leave the source untouched on a miss or error. The general decoder
    /// must still see all labels, runs, summaries and structured samples.
    pub fn encode(&mut self, chunk: &mut Chunk, cat: &Catalog) -> Result<bool> {
        self.coordinates.clear();
        self.values.clear();
        let result = self.try_encode(chunk, cat);
        if self.values.capacity() > *packed::LENGTHS.end() {
            *self = Self::default();
        }
        result
    }

    fn try_encode(&mut self, chunk: &mut Chunk, cat: &Catalog) -> Result<bool> {
        let mut data = chunk.payload.as_slice();
        if cat.is_empty()
            || data.is_empty()
            || data.len() != chunk.logical as usize
            || data.len() > super::routing::MAX_GROUP
        {
            return Ok(false);
        }
        let mut prior = None;
        let mut next = None;
        let mut sequential = true;
        let mut timestamp = 0;
        while !data.is_empty() {
            let Some(header) = data.split_off(..10) else {
                return Ok(false);
            };
            let ordinal = u32::from_le_bytes(header[..4].try_into()?);
            if header[4..8] != [0; 4]
                || ordinal as usize >= model::MAX_POINTS
                || prior.is_some_and(|p| ordinal <= p)
            {
                return Ok(false);
            }
            prior = Some(ordinal);
            let len = u16::from_le_bytes(header[8..].try_into()?) as usize;
            let Some(key) = data.split_off(..len) else {
                return Ok(false);
            };
            let Some(point) = data.split_off(..20) else {
                return Ok(false);
            };
            if point[16..] != [0; 4] {
                return Ok(false);
            }
            // Exact equality against a validated key in *this shard* proves both
            // canonical form and placement. Neither a hash nor a guessed ID suffices.
            let predicted = next.filter(|&id| (id as usize) < cat.len() && cat.key_equals(id, key));
            let Some(id) = predicted.or_else(|| cat.find(model::fingerprint(key), key)) else {
                return Ok(false);
            };
            let ts = i64::from_le_bytes(point[..8].try_into()?);
            if next.is_none() {
                timestamp = ts;
            } else {
                sequential &= next == Some(id) && timestamp == ts;
            }
            next = Some(id + 1);
            self.coordinates.push((id, ts));
            self.values
                .push(u64::from_le_bytes(point[8..16].try_into()?));
        }
        ensure!(
            super::routing::authentic(chunk),
            "sub-batch digest mismatch"
        );
        self.finish(chunk, sequential, timestamp);
        Ok(true)
    }

    fn finish(&self, chunk: &mut Chunk, sequential: bool, timestamp: i64) {
        // The indexed representation is smaller than the authenticated input.
        // Reuse that allocation until the proposal has been serialized.
        let out = &mut chunk.payload;
        out.clear();
        if sequential {
            out.push(SEQUENTIAL);
            out.extend_from_slice(&self.coordinates[0].0.to_le_bytes());
            out.extend_from_slice(&timestamp.to_le_bytes());
            if packed::LENGTHS.contains(&self.values.len())
                && let Some(window) = packed::Window::from_mask(kernel::variation(&self.values))
            {
                out[0] = PACKED;
                out.extend_from_slice(&(self.values.len() as u32).to_le_bytes());
                window.append(out, &self.values);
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
    ensure!(
        !data.is_empty() && chunk.logical as usize <= super::routing::MAX_GROUP,
        "invalid indexed write"
    );
    let valid = |n: usize| n > 0 && n <= model::MAX_POINTS && n * 30 <= chunk.logical as usize;
    match data[0] {
        SEQUENTIAL | PACKED if data.len() >= 13 => {
            let start = u32::from_le_bytes(data[1..5].try_into()?);
            let ts = i64::from_le_bytes(data[5..13].try_into()?);
            let run = if data[0] == PACKED {
                ensure!(data.len() >= 17, "short packed series header");
                let n = u32::from_le_bytes(data[13..17].try_into()?) as usize;
                ensure!(
                    valid(n) && start as usize + n <= series,
                    "invalid packed series range"
                );
                let mut body = &data[17..];
                let values = packed::take(&mut body, n)?;
                ensure!(body.is_empty(), "trailing packed series data");
                values
            } else {
                let (values, tail) = data[13..].as_chunks::<8>();
                ensure!(
                    tail.is_empty()
                        && valid(values.len())
                        && start as usize + values.len() <= series,
                    "invalid sequential series range"
                );
                packed::Run::literal(values)
            };
            kernel::indexed::expand(out, start, ts, run);
        }
        SCATTER => {
            let (points, tail) = data[1..].as_chunks::<20>();
            let id = |p: &[u8; 20]| u32::from_le_bytes([p[0], p[1], p[2], p[3]]);
            ensure!(
                tail.is_empty()
                    && valid(points.len())
                    && points.iter().all(|p| (id(p) as usize) < series),
                "invalid scattered series range"
            );
            out.replace_resolved(points.iter().map(|p| {
                (
                    id(p),
                    i64::from_le_bytes([p[4], p[5], p[6], p[7], p[8], p[9], p[10], p[11]]),
                    u64::from_le_bytes([p[12], p[13], p[14], p[15], p[16], p[17], p[18], p[19]]),
                )
            }));
        }
        _ => anyhow::bail!("unknown indexed write"),
    }
    Ok(())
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
        let mut labels = labels::Cache::default();
        let mut encoder = Encoder::default();
        let sender = labels::Seen::default();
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
                // Prefix IDs are valid but not part of this submission.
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
                // Decoding a shorter scatter after a failed frame must not
                // leak the trailing points of the previous sequential run.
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
}
