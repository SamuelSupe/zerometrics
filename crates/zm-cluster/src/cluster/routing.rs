//! Routing never consults the process-local catalog or a floating point value.
use super::{
    config::{FRAME, Shard, VERSION},
    wire::{Chunk, Id},
};
use crate::model::{self, Batch, SampleRef};
#[cfg(zero_native)]
use crate::tenant::routing::encode;
pub use crate::tenant::routing::{ROUTING_VERSION, group_shard, shard, shard_for_layout};
use crate::tenant::{Ha, TenantId};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;

// Amortize the native call over consecutive distinct keys. Long runs are
// already routed once. Never stage a large key more than once per run.
// The receiving store independently verifies placement via shard().
#[cfg(zero_native)]
struct Prefetch {
    block: crate::kernel::route::Block,
    first: usize,
    slots: [Shard; crate::kernel::route::WIDTH],
    n: usize,
}
#[cfg(zero_native)]
impl Prefetch {
    fn new(count: Shard) -> Self {
        Self {
            block: crate::kernel::route::Block::new((count - 1) as u64),
            first: 0,
            slots: [0; crate::kernel::route::WIDTH],
            n: 0,
        }
    }
    fn get(&mut self, tenant: TenantId, batch: &Batch, i: usize, ha: Option<&Ha>) -> Option<Shard> {
        use crate::kernel::route::{MAX, WIDTH};
        if i >= self.first + self.n {
            let items = &batch.points[i..batch.len().min(i + WIDTH)];
            let count = items
                .iter()
                .enumerate()
                .take_while(|(j, p)| {
                    batch.key_bytes(p.key).len() <= MAX - 9
                        && (*j == 0 || p.key.hash != items[*j - 1].key.hash)
                })
                .count();
            if count < 2 {
                return None;
            }
            for (j, p) in items[..count].iter().enumerate() {
                let key = batch.key_bytes(p.key);
                self.block.push(j, |row| {
                    let mut n = 0;
                    encode(ROUTING_VERSION, tenant, key, ha, |bytes| {
                        row[n..n + bytes.len()].copy_from_slice(bytes);
                        n += bytes.len();
                    });
                    n
                });
            }
            for (slot, &hash) in self.slots.iter_mut().zip(self.block.finish(count)) {
                *slot = hash as Shard;
            }
            self.first = i;
            self.n = count;
        }
        Some(self.slots[i - self.first])
    }
}

pub(super) fn digest(
    tenant: TenantId,
    dictionary: u64,
    shard: Shard,
    id: Id,
    sequence: u32,
    body: &[u8],
) -> [u8; 32] {
    let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
    hash.update(&VERSION.to_le_bytes());
    hash.update(&tenant.get().to_le_bytes());
    hash.update(&dictionary.to_le_bytes());
    hash.update(&shard.to_le_bytes());
    hash.update(&id.bytes());
    hash.update(&sequence.to_le_bytes());
    hash.update(body);
    hash.finish().as_ref().try_into().unwrap()
}
pub(super) fn authentic(c: &Chunk) -> bool {
    digest(
        c.tenant,
        c.dictionary,
        c.shard,
        c.id,
        c.sequence,
        &c.payload,
    ) == c.digest
}

const TARGET: usize = 256 * 1024;
pub(super) const MAX_GROUP: usize = FRAME - 1024;
// A key run is independent of an OTLP Summary. The run is a compact
// representation of individual samples, with no new atomicity guarantee.
const RUN: u32 = 1 << 31;
const COLUMN: u32 = 1 << 30;
const MAX_RUN: usize = 4096;

#[derive(Default)]
struct Builder {
    bytes: Vec<u8>,
    sequence: u32,
    logical: usize,
}
impl Builder {
    fn flush(
        &mut self,
        tenant: TenantId,
        dictionary: u64,
        id: Id,
        shard: Shard,
        out: &mut Vec<Chunk>,
    ) {
        if self.bytes.is_empty() {
            return;
        }
        let payload = std::mem::take(&mut self.bytes);
        out.push(Chunk {
            tenant,
            dictionary,
            shard,
            id,
            sequence: self.sequence,
            logical: self.logical as u32,
            digest: digest(tenant, dictionary, shard, id, self.sequence, &payload),
            payload,
        });
        self.logical = 0;
        self.sequence += 1;
    }
}

fn same_key(batch: &Batch, key: model::Key, other: model::Key) -> bool {
    if key.hash != other.hash {
        return false;
    }
    let (a, b) = (batch.key_bytes(key), batch.key_bytes(other));
    std::ptr::eq(a, b) || crate::kernel::key_equal(a, b)
}
fn put_key(data: &mut Vec<u8>, key: &[u8]) -> Result<()> {
    let len = u16::try_from(key.len()).context("series key exceeds u16 limit")?;
    data.extend_from_slice(&len.to_le_bytes());
    data.extend_from_slice(key);
    Ok(())
}
fn put_sample(data: &mut Vec<u8>, p: SampleRef<'_>) -> Result<()> {
    let len = u32::try_from(p.detail.len()).context("sample detail exceeds u32 limit")?;
    data.extend_from_slice(&p.ts.to_le_bytes());
    data.extend_from_slice(&p.bits.to_le_bytes());
    data.extend_from_slice(&len.to_le_bytes());
    data.extend_from_slice(p.detail);
    Ok(())
}

/// Size check the entire request before sending its first sub-batch. Bound
/// even a constant column by its uncompressed cost at the receiving writer.
#[cfg(test)]
pub fn partition(
    tenant: TenantId,
    dictionary: u64,
    batch: &Batch,
    count: Shard,
    id: Id,
    limit: usize,
) -> Result<Vec<Chunk>> {
    partition_for(tenant, dictionary, batch, count, id, limit, None)
}
pub fn partition_for(
    tenant: TenantId,
    dictionary: u64,
    batch: &Batch,
    count: Shard,
    id: Id,
    limit: usize,
    ha: Option<&Ha>,
) -> Result<Vec<Chunk>> {
    ensure!(count > 0 && count.is_power_of_two(), "invalid shard count");
    let mut shards = BTreeMap::<Shard, Builder>::new();
    let mut result = Vec::new();
    let mut summaries = batch.summaries.iter().peekable();
    let mut i = 0;
    let mut buf = Vec::new();
    let mut columns = crate::storage::Columns::default();
    let mut pairs = Vec::new();
    let mut logical = 0;
    #[cfg(zero_native)]
    let mut routes = (batch.len() >= 2 && crate::kernel::enabled()).then(|| Prefetch::new(count));
    while i < batch.len() {
        let item = &batch.points[i];
        let key = batch.key_bytes(item.key);
        #[cfg(zero_native)]
        let s = routes
            .as_mut()
            .and_then(|r| r.get(tenant, batch, i, ha))
            .unwrap_or_else(|| group_shard(tenant, key, count, &mut buf, ha));
        #[cfg(not(zero_native))]
        let s = group_shard(tenant, key, count, &mut buf, ha);
        let summary = summaries.next_if(|r| r.start == i);
        let is_summary = summary.is_some();
        let mut size = 8;
        let mut dense = false;
        let end = if let Some(range) = summary {
            let end = range.end;
            ensure!(end > i + 1 && end <= batch.len(), "invalid Summary group");
            for member in &batch.points[i..end] {
                let bytes = batch.key_bytes(member.key);
                ensure!(
                    group_shard(tenant, bytes, count, &mut buf, ha) == s,
                    "Summary spans shards"
                );
                size += 22 + bytes.len() + batch.sample(member).detail.len();
            }
            end
        } else {
            let mut end = i + 1;
            let stop = summaries
                .peek()
                .map_or(batch.len(), |r| r.start)
                .min(i + MAX_RUN);
            let first = batch.sample(item);
            size += 22 + key.len() + first.detail.len();
            dense = first.detail.is_empty();
            while end < stop {
                let next = &batch.points[end];
                if !same_key(batch, item.key, next.key) {
                    break;
                }
                let p = batch.sample(next);
                if size + 20 + p.detail.len() > TARGET {
                    break;
                }
                dense &= p.detail.is_empty() && p.ts > batch.points[end - 1].ts;
                size += 20 + p.detail.len();
                end += 1;
            }
            end
        };
        ensure!(size <= MAX_GROUP, "atomic group exceeds 4 MiB");
        logical += size;
        ensure!(logical <= limit, "routed batch exceeds ingress budget");
        let b = shards.entry(s).or_default();
        if b.logical + size > TARGET {
            b.flush(tenant, dictionary, id, s, &mut result);
        }
        b.logical += size;
        let data = &mut b.bytes;
        let n = (end - i) as u32;
        let packed = dense && end - i >= crate::storage::Columns::MIN_POINTS;
        let members = if is_summary {
            n
        } else if packed {
            RUN | COLUMN | n
        } else if n > 1 {
            RUN | n
        } else {
            0
        };
        data.extend_from_slice(&(i as u32).to_le_bytes());
        data.extend_from_slice(&members.to_le_bytes());
        if packed {
            put_key(data, key)?;
            pairs.clear();
            pairs.extend(batch.points[i..end].iter().map(|p| [p.ts as u64, p.bits]));
            let offset = data.len();
            data.extend_from_slice(&[0; 4]);
            columns.pack(&pairs, data)?;
            let len = u32::try_from(data.len() - offset - 4)?;
            data[offset..offset + 4].copy_from_slice(&len.to_le_bytes());
        } else {
            data.reserve(size - 8);
            for (j, p) in batch.points[i..end].iter().enumerate() {
                if j == 0 || is_summary {
                    put_key(data, batch.key_bytes(p.key))?;
                }
                put_sample(data, batch.sample(p))?;
            }
        }
        i = end;
    }
    ensure!(summaries.next().is_none(), "unconsumed atomic group");
    for (s, mut b) in shards {
        b.flush(tenant, dictionary, id, s, &mut result);
    }
    Ok(result)
}
fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    data.split_off(..n).context("truncated cluster batch")
}
fn word(data: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(take(data, 4)?.try_into()?))
}

#[cfg(test)]
fn decode(chunk: &Chunk, count: Shard) -> Result<(Batch, Vec<u32>)> {
    decode_for(chunk, count, None)
}
pub fn decode_for(chunk: &Chunk, count: Shard, ha: Option<&Ha>) -> Result<(Batch, Vec<u32>)> {
    let mut data = chunk.payload.as_slice();
    ensure!(
        count > 0
            && count.is_power_of_two()
            && !data.is_empty()
            && data.len() <= MAX_GROUP
            && (chunk.logical as usize) <= MAX_GROUP
            && chunk.shard < count,
        "invalid sub-batch"
    );
    ensure!(authentic(chunk), "sub-batch digest mismatch");
    let mut out = Batch::default();
    let mut scratch = Vec::new();
    let mut order = Vec::new();
    let mut logical = 0usize;
    let mut pairs = Vec::new();
    let mut unpacked = Vec::new();
    while !data.is_empty() {
        let ordinal = word(&mut data)?;
        let tag = word(&mut data)?;
        let run = tag & RUN != 0;
        let packed = tag & COLUMN != 0;
        let members = (tag & !(RUN | COLUMN)) as usize;
        let n = members.max(1);
        ensure!(
            (tag == 0 || members >= 2)
                && (!packed || run)
                && (!run || n <= MAX_RUN)
                && ordinal as usize + n <= model::MAX_POINTS
                && order.last().is_none_or(|o| *o < ordinal),
            "bad atomic boundary"
        );
        let start = out.len();
        logical += 8 + n * 20;
        ensure!(logical <= chunk.logical as usize, "oversized decoded batch");
        let mut read_key = |data: &mut &[u8], out: &mut Batch| -> Result<model::Key> {
            let n = u16::from_le_bytes(take(data, 2)?.try_into()?) as usize;
            logical += n + 2;
            let bytes = take(data, n)?;
            let key = out.canonical_key(bytes)?;
            ensure!(
                group_shard(chunk.tenant, bytes, count, &mut scratch, ha) == chunk.shard,
                "wrong shard"
            );
            Ok(key)
        };
        let key = read_key(&mut data, &mut out)?;
        if packed {
            let size = word(&mut data)? as usize;
            let bytes = take(&mut data, size)?;
            pairs.clear();
            crate::storage::Columns::unpack(bytes, n, &mut unpacked, |values| {
                pairs.extend_from_slice(values)
            })?;
            ensure!(pairs.len() == n, "packed column length mismatch");
            for &[ts, bits] in &pairs {
                out.push(
                    key,
                    SampleRef {
                        ts: ts as i64,
                        bits,
                        detail: &[],
                    },
                )?;
            }
        } else {
            let mut details = 0;
            for j in 0..n {
                let current = if j == 0 || run {
                    key
                } else {
                    read_key(&mut data, &mut out)?
                };
                let ts = i64::from_le_bytes(take(&mut data, 8)?.try_into()?);
                let bits = u64::from_le_bytes(take(&mut data, 8)?.try_into()?);
                let size = word(&mut data)? as usize;
                details += size;
                out.push(
                    current,
                    SampleRef {
                        ts,
                        bits,
                        detail: take(&mut data, size)?,
                    },
                )?;
            }
            logical += details;
        }
        order.extend(ordinal..ordinal + n as u32);
        if members != 0 && !run {
            out.summaries.push(start..out.len());
        }
    }
    ensure!(
        logical == chunk.logical as usize && logical <= MAX_GROUP,
        "wrong decoded sub-batch size"
    );
    Ok((out, order))
}
#[cfg(test)]
mod tests {
    use super::*;
    fn key(name: &str, extra: &[(&str, &str)]) -> Vec<u8> {
        let mut fields = vec![(model::NAME, name)];
        fields.extend_from_slice(extra);
        let mut k = Vec::new();
        model::encode_key(&mut fields, &mut k).unwrap();
        k
    }
    #[test]
    fn routing_version_vectors() {
        let tenant = "101".parse().unwrap();
        let mut buf = vec![];
        for (name, extra, expected, number) in [
            (
                "rpc",
                &[][..],
                "056500000000000000080003005f5f6e616d655f5f727063",
                27,
            ),
            (
                "_count_sum",
                &[("zone", "")][..],
                "056500000000000000080000005f5f6e616d655f5f",
                8,
            ),
            (
                "π",
                &[("a", "东")][..],
                "056500000000000000080002005f5f6e616d655f5fcf800100030061e4b89c",
                58,
            ),
        ] {
            let got = shard(tenant, &key(name, extra), 64, &mut buf);
            assert_eq!(
                buf.iter().map(|b| format!("{b:02x}")).collect::<String>(),
                expected
            );
            assert_eq!(got, number);
        }
        let s = shard(tenant, &key("rpc", &[]), 64, &mut buf);
        for name in ["rpc_sum", "rpc_sum_count", "rpc_count_sum_count"] {
            assert_eq!(
                shard(tenant, &key(name, &[("quantile", "0.95")]), 64, &mut buf),
                s
            );
        }
    }
    #[test]
    fn atomic_frames_preserve_identity_and_bits() {
        let mut batch = Batch::default();
        for name in ["rpc_sum_sum", "rpc_sum_count", "rpc_sum"] {
            let key = batch
                .key(&mut [(model::NAME, name), ("service", "api")])
                .unwrap();
            batch
                .push(
                    key,
                    SampleRef {
                        ts: -27,
                        bits: 0x7ff0000000000002,
                        detail: &[],
                    },
                )
                .unwrap();
        }
        batch.summaries.push(0..3);
        let mut frames =
            partition("101".parse().unwrap(), 1, &batch, 64, Id(3, 4), MAX_GROUP).unwrap();
        assert_eq!(frames.len(), 1);
        let (output, o) = decode(&frames[0], 64).unwrap();
        assert_eq!(o, [0, 1, 2]);
        assert_eq!(output.summaries, batch.summaries);
        for (a, b) in output.points.iter().zip(&batch.points) {
            assert_eq!(output.key_bytes(a.key), batch.key_bytes(b.key));
            assert_eq!(output.sample(a), batch.sample(b));
        }
        frames[0].shard ^= 1;
        assert!(decode(&frames[0], 64).is_err());
        frames[0].shard ^= 1;
        frames[0].payload.pop();
        assert!(decode(&frames[0], 64).is_err());
    }
    #[test]
    fn repeated_keys_are_bounded_and_preserve_arrival_order() {
        let mut input = Batch::default();
        let label = "a".repeat(60_000);
        let key = input
            .key(&mut [(model::NAME, "bulk"), ("large", &label)])
            .unwrap();
        for i in 0..12_345 {
            let ts = if i == 4291 { 7 } else { i };
            input
                .push(
                    key,
                    SampleRef {
                        ts,
                        bits: (i as u64).rotate_left(17),
                        detail: &[],
                    },
                )
                .unwrap();
        }
        let frames = partition("101".parse().unwrap(), 1, &input, 64, Id(0, 7), 1 << 20).unwrap();
        assert!(frames.len() > 1);
        assert!(frames.iter().map(|f| f.payload.len()).sum::<usize>() < 1 << 20);
        let mut cursor = 0;
        for chunk in frames {
            let (output, ordinals) = decode(&chunk, 64).unwrap();
            assert!(output.summaries.is_empty());
            assert!(output.byte_size() < 1 << 20);
            for (p, i) in output.points.iter().zip(ordinals) {
                assert_eq!(i as usize, cursor);
                assert_eq!(input.sample(&input.points[cursor]), output.sample(p));
                cursor += 1;
            }
            let mut short = chunk;
            short.logical -= 1;
            assert!(decode(&short, 64).is_err());
        }
        assert_eq!(cursor, input.len());
        assert!(partition("101".parse().unwrap(), 1, &input, 64, Id(1, 8), TARGET).is_err());
    }

    #[test]
    fn decode_rejects_decompression_bomb_bad_counts_and_malformed_frames() {
        let tenant: TenantId = "101".parse().unwrap();
        let mut batch = Batch::default();
        let key = batch
            .key(&mut [(model::NAME, "http_requests"), ("job", "api")])
            .unwrap();
        // Dense ascending float run triggers COLUMN compression.
        for i in 0..32 {
            batch
                .push(key, SampleRef::float(1000 + i * 1000, i as f64 * 1.5))
                .unwrap();
        }
        // Invalid shard counts (0 or non-power-of-two) must be rejected.
        assert!(partition(tenant, 1, &batch, 0, Id(1, 1), MAX_GROUP).is_err());
        assert!(partition(tenant, 1, &batch, 3, Id(1, 1), MAX_GROUP).is_err());

        let frames = partition(tenant, 1, &batch, 64, Id(1, 2), MAX_GROUP).unwrap();
        assert_eq!(frames.len(), 1);
        let chunk = &frames[0];
        let (decoded, ordinals) = decode(chunk, 64).unwrap();
        assert_eq!(decoded.len(), 32);
        assert_eq!(ordinals, (0..32u32).collect::<Vec<_>>());
        assert!(decode(chunk, 0).is_err());
        assert!(decode(chunk, 3).is_err());

        // Oversized logical claim (decompression bomb) rejected immediately before unpacking.
        let mut bomb = chunk.clone();
        bomb.logical = u32::MAX;
        assert!(decode(&bomb, 64).is_err());

        // Craft malformed tags with valid digest to verify structural tag checks.
        let sign = |mut c: Chunk| {
            c.digest = digest(
                c.tenant,
                c.dictionary,
                c.shard,
                c.id,
                c.sequence,
                &c.payload,
            );
            c
        };
        for bad_tag in [
            RUN,                        // RUN with 0 members
            RUN | 1,                    // RUN with 1 member
            COLUMN | 2,                 // COLUMN without RUN
            RUN | (MAX_RUN as u32 + 1), // exceeds MAX_RUN
        ] {
            let mut bad = chunk.clone();
            bad.payload[4..8].copy_from_slice(&bad_tag.to_le_bytes());
            assert!(decode(&sign(bad), 64).is_err(), "tag {bad_tag:#x}");
        }

        // Truncated packed column payload must fail cleanly.
        let mut trunc = chunk.clone();
        trunc.payload.truncate(trunc.payload.len() - 4);
        assert!(decode(&sign(trunc), 64).is_err());

        // Empty payload must fail cleanly.
        let mut empty = chunk.clone();
        empty.payload.clear();
        empty.logical = 0;
        assert!(decode(&sign(empty), 64).is_err());

        // Summary spanning different shards must be rejected at partition time.
        let mut cross = Batch::default();
        let mut s_first = None;
        let mut buf = Vec::new();
        for i in 0..256 {
            let host = format!("h-{i}");
            let k = cross
                .key(&mut [(model::NAME, "span_metric"), ("host", &host)])
                .unwrap();
            let s = shard(tenant, cross.key_bytes(k), 64, &mut buf);
            if let Some(first) = s_first {
                if s != first {
                    cross.push(k, SampleRef::float(1000, 2.0)).unwrap();
                    break;
                }
            } else {
                s_first = Some(s);
                cross.push(k, SampleRef::float(1000, 1.0)).unwrap();
            }
        }
        assert_eq!(cross.len(), 2);
        cross.summaries.push(0..2);
        assert!(partition(tenant, 1, &cross, 64, Id(2, 2), MAX_GROUP).is_err());
    }
}
