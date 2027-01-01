//! Routing never consults the process-local catalog or a floating point value.
use super::config::{FRAME, Shard, VERSION};
use super::wire::{Chunk, Id};
use crate::model::{self, Batch, SampleRef};
#[cfg(zero_native)]
use crate::tenant::routing::encode;
pub use crate::tenant::routing::{ROUTING_VERSION, group_shard, shard, shard_for_layout};
use crate::tenant::{Ha, TenantId};
use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;

#[cfg(zero_native)]
struct Prefetch(
    crate::kernel::route::Block,
    usize,
    [Shard; crate::kernel::route::WIDTH],
    usize,
);
#[cfg(zero_native)]
impl Prefetch {
    fn new(count: Shard) -> Self {
        let blk = crate::kernel::route::Block::new((count - 1) as u64);
        Self(blk, 0, [0; crate::kernel::route::WIDTH], 0)
    }
    fn get(&mut self, tenant: TenantId, b: &Batch, i: usize, ha: Option<&Ha>) -> Option<Shard> {
        use crate::kernel::route::{MAX, WIDTH};
        if i >= self.1 + self.3 {
            let items = &b.points[i..b.len().min(i + WIDTH)];
            let count = items
                .iter()
                .enumerate()
                .take_while(|&(j, p)| {
                    b.key_bytes(p.key).len() <= MAX - 9
                        && (j == 0 || p.key.hash != items[j - 1].key.hash)
                })
                .count();
            if count < 2 {
                return None;
            }
            for (j, p) in items[..count].iter().enumerate() {
                let key = b.key_bytes(p.key);
                self.0.push(j, |row| {
                    let mut n = 0;
                    encode(ROUTING_VERSION, tenant, key, ha, |s| {
                        row[n..n + s.len()].copy_from_slice(s);
                        n += s.len();
                    });
                    n
                });
            }
            for (s, &h) in self.2.iter_mut().zip(self.0.finish(count)) {
                *s = h as Shard;
            }
            (self.1, self.3) = (i, count);
        }
        Some(self.2[i - self.1])
    }
}

pub(super) fn digest_header(
    t: TenantId,
    d: u64,
    s: Shard,
    id: Id,
    seq: u32,
) -> ring::digest::Context {
    let mut h = ring::digest::Context::new(&ring::digest::SHA256);
    h.update(&VERSION.to_le_bytes());
    h.update(&t.get().to_le_bytes());
    h.update(&d.to_le_bytes());
    h.update(&s.to_le_bytes());
    h.update(&id.bytes());
    h.update(&seq.to_le_bytes());
    h
}
pub(super) fn digest(t: TenantId, d: u64, s: Shard, id: Id, seq: u32, body: &[u8]) -> [u8; 32] {
    let mut h = digest_header(t, d, s, id, seq);
    h.update(body);
    h.finish().as_ref().try_into().unwrap()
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
const RUN: u32 = 1 << 31;
const COLUMN: u32 = 1 << 30;
const MAX_RUN: usize = 4096;
pub(super) type ScalarEntry<'a> = (u32, &'a [u8], &'a [u8], i64, &'a [u8]);

pub(super) fn next_scalar<'a>(data: &mut &'a [u8]) -> Option<ScalarEntry<'a>> {
    let n = u16::from_le_bytes(data.get(8..10)?.try_into().ok()?) as usize;
    let labels = data.split_off(..10 + n)?;
    let ord = u32::from_le_bytes(labels[..4].try_into().ok()?);
    let pt = data.split_off(..20)?;
    let ok = labels[4..8] == [0; 4] && pt[16..] == [0; 4] && (ord as usize) < model::MAX_POINTS;
    let ts = i64::from_le_bytes(pt[..8].try_into().ok()?);
    ok.then_some((ord, labels, &labels[10..], ts, &pt[8..16]))
}

#[derive(Default)]
struct Builder(Vec<u8>, u32, usize);
impl Builder {
    fn flush(
        &mut self,
        tenant: TenantId,
        dictionary: u64,
        id: Id,
        shard: Shard,
        out: &mut Vec<Chunk>,
    ) {
        if self.0.is_empty() {
            return;
        }
        let payload = std::mem::take(&mut self.0);
        let (sequence, logical) = (self.1, self.2 as u32);
        let digest = digest(tenant, dictionary, shard, id, sequence, &payload);
        out.push(Chunk {
            tenant,
            dictionary,
            shard,
            id,
            sequence,
            logical,
            digest,
            payload,
        });
        (self.2, self.1) = (0, sequence + 1);
    }
}

fn same_key(b: &Batch, x: model::Key, y: model::Key) -> bool {
    x.hash == y.hash && {
        let (a, b) = (b.key_bytes(x), b.key_bytes(y));
        std::ptr::eq(a, b) || crate::kernel::key_equal(a, b)
    }
}
fn put_key(data: &mut Vec<u8>, key: &[u8]) -> Result<()> {
    let len = u16::try_from(key.len()).context("key exceeds u16")?;
    data.extend_from_slice(&len.to_le_bytes());
    data.extend_from_slice(key);
    Ok(())
}
fn put_sample(data: &mut Vec<u8>, p: SampleRef<'_>) -> Result<()> {
    let dlen = u32::try_from(p.detail.len()).context("detail exceeds u32")?;
    data.extend_from_slice(&p.ts.to_le_bytes());
    data.extend_from_slice(&p.bits.to_le_bytes());
    data.extend_from_slice(&dlen.to_le_bytes());
    data.extend_from_slice(p.detail);
    Ok(())
}

#[cfg(test)]
pub fn partition(
    t: TenantId,
    d: u64,
    b: &Batch,
    c: Shard,
    id: Id,
    lim: usize,
) -> Result<Vec<Chunk>> {
    partition_for(t, d, b, c, id, lim, None)
}
pub fn partition_for(
    tenant: TenantId,
    dict: u64,
    batch: &Batch,
    count: Shard,
    id: Id,
    limit: usize,
    ha: Option<&Ha>,
) -> Result<Vec<Chunk>> {
    ensure!(count > 0 && count.is_power_of_two(), "invalid shard count");
    let (mut shards, mut result) = (BTreeMap::<Shard, Builder>::new(), vec![]);
    let (mut buf, mut pairs) = (vec![], vec![]);
    let (mut summaries, mut cols) = (
        batch.summaries.iter().peekable(),
        crate::storage::Columns::default(),
    );
    let (mut i, mut logical) = (0, 0);
    #[cfg(zero_native)]
    let mut routes = (batch.len() >= 2 && crate::kernel::enabled()).then(|| Prefetch::new(count));
    while i < batch.len() {
        let (item, key) = (&batch.points[i], batch.key_bytes(batch.points[i].key));
        #[cfg(zero_native)]
        let s = routes
            .as_mut()
            .and_then(|r| r.get(tenant, batch, i, ha))
            .unwrap_or_else(|| group_shard(tenant, key, count, &mut buf, ha));
        #[cfg(not(zero_native))]
        let s = group_shard(tenant, key, count, &mut buf, ha);
        let summary = summaries.next_if(|r| r.start == i);
        let (is_sum, mut size, mut dense) = (summary.is_some(), 8, false);
        let end = if let Some(range) = summary {
            ensure!(
                range.end > i + 1 && range.end <= batch.len(),
                "invalid Summary group"
            );
            for m in &batch.points[i..range.end] {
                let kb = batch.key_bytes(m.key);
                ensure!(
                    group_shard(tenant, kb, count, &mut buf, ha) == s,
                    "Summary spans shards"
                );
                size += 22 + kb.len() + batch.sample(m).detail.len();
            }
            range.end
        } else {
            let stop = summaries
                .peek()
                .map_or(batch.len(), |r| r.start)
                .min(i + MAX_RUN);
            let (mut end, first) = (i + 1, batch.sample(item));
            (size, dense) = (
                size + 22 + key.len() + first.detail.len(),
                first.detail.is_empty(),
            );
            while end < stop && same_key(batch, item.key, batch.points[end].key) {
                let p = batch.sample(&batch.points[end]);
                if size + 20 + p.detail.len() > TARGET {
                    break;
                }
                dense &= p.detail.is_empty() && p.ts > batch.points[end - 1].ts;
                size += 20 + p.detail.len();
                end += 1;
            }
            end
        };
        logical += size;
        ensure!(
            size <= MAX_GROUP && logical <= limit,
            "batch exceeds group or ingress budget"
        );
        let b = shards.entry(s).or_default();
        if b.2 + size > TARGET {
            b.flush(tenant, dict, id, s, &mut result);
        }
        b.2 += size;
        let (data, n) = (&mut b.0, (end - i) as u32);
        let packed = dense && end - i >= crate::storage::Columns::MIN_POINTS;
        let members = if is_sum {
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
            let off = data.len();
            data.extend_from_slice(&[0; 4]);
            cols.pack(&pairs, data)?;
            let len = u32::try_from(data.len() - off - 4)?;
            data[off..off + 4].copy_from_slice(&len.to_le_bytes());
        } else {
            data.reserve(size - 8);
            for (j, p) in batch.points[i..end].iter().enumerate() {
                if j == 0 || is_sum {
                    put_key(data, batch.key_bytes(p.key))?;
                }
                put_sample(data, batch.sample(p))?;
            }
        }
        i = end;
    }
    ensure!(summaries.next().is_none(), "unconsumed atomic group");
    for (s, mut b) in shards {
        b.flush(tenant, dict, id, s, &mut result);
    }
    Ok(result)
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    data.split_off(..n).context("truncated batch")
}
fn le16(data: &mut &[u8]) -> Result<u16> {
    Ok(u16::from_le_bytes(take(data, 2)?.try_into()?))
}
fn le32(data: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(take(data, 4)?.try_into()?))
}
fn le64(data: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(take(data, 8)?.try_into()?))
}

#[cfg(test)]
fn decode(chunk: &Chunk, count: Shard) -> Result<(Batch, Vec<u32>)> {
    decode_for(chunk, count, None)
}
pub fn decode_for(chunk: &Chunk, count: Shard, ha: Option<&Ha>) -> Result<(Batch, Vec<u32>)> {
    let mut data = chunk.payload.as_slice();
    let valid = count > 0
        && count.is_power_of_two()
        && !data.is_empty()
        && data.len() <= MAX_GROUP
        && (chunk.logical as usize) <= MAX_GROUP
        && chunk.shard < count;
    ensure!(valid && authentic(chunk), "invalid sub-batch or digest");
    let (mut out, mut scratch, mut order) = (Batch::default(), vec![], vec![]);
    let (mut logical, mut pairs, mut unpacked) = (0usize, vec![], vec![]);
    while !data.is_empty() {
        let (ord, tag) = (le32(&mut data)?, le32(&mut data)?);
        let (run, packed) = (tag & RUN != 0, tag & COLUMN != 0);
        let members = (tag & !(RUN | COLUMN)) as usize;
        let n = members.max(1);
        let ok = (tag == 0 || members >= 2)
            && (!packed || run)
            && (!run || n <= MAX_RUN)
            && ord as usize + n <= model::MAX_POINTS
            && order.last().is_none_or(|o| *o < ord);
        ensure!(ok, "bad atomic boundary");
        let start = out.len();
        logical += 8 + n * 20;
        ensure!(logical <= chunk.logical as usize, "oversized decoded batch");
        let mut read_key = |d: &mut &[u8], o: &mut Batch, l: &mut usize| -> Result<model::Key> {
            let klen = le16(d)? as usize;
            *l += klen + 2;
            let bytes = take(d, klen)?;
            let key = o.canonical_key(bytes)?;
            let got = group_shard(chunk.tenant, bytes, count, &mut scratch, ha);
            ensure!(got == chunk.shard, "wrong shard");
            Ok(key)
        };
        let key = read_key(&mut data, &mut out, &mut logical)?;
        if packed {
            let size = le32(&mut data)? as usize;
            pairs.clear();
            let raw = take(&mut data, size)?;
            crate::storage::Columns::unpack(raw, n, &mut unpacked, |v| pairs.extend_from_slice(v))?;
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
            for j in 0..n {
                let cur = if j == 0 || run {
                    key
                } else {
                    read_key(&mut data, &mut out, &mut logical)?
                };
                let (ts, bits, dlen) = (
                    le64(&mut data)? as i64,
                    le64(&mut data)?,
                    le32(&mut data)? as usize,
                );
                logical += dlen;
                out.push(
                    cur,
                    SampleRef {
                        ts,
                        bits,
                        detail: take(&mut data, dlen)?,
                    },
                )?;
            }
        }
        order.extend(ord..ord + n as u32);
        if members != 0 && !run {
            out.summaries.push(start..out.len());
        }
    }
    ensure!(
        logical == chunk.logical as usize && logical <= MAX_GROUP,
        "wrong decoded size"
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
        for i in 0..32 {
            batch
                .push(key, SampleRef::float(1000 + i * 1000, i as f64 * 1.5))
                .unwrap();
        }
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
        let mut bomb = chunk.clone();
        bomb.logical = u32::MAX;
        assert!(decode(&bomb, 64).is_err());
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
        for bad_tag in [RUN, RUN | 1, COLUMN | 2, RUN | (MAX_RUN as u32 + 1)] {
            let mut bad = chunk.clone();
            bad.payload[4..8].copy_from_slice(&bad_tag.to_le_bytes());
            assert!(decode(&sign(bad), 64).is_err(), "tag {bad_tag:#x}");
        }
        let mut trunc = chunk.clone();
        trunc.payload.truncate(trunc.payload.len() - 4);
        assert!(decode(&sign(trunc), 64).is_err());
        let mut empty = chunk.clone();
        empty.payload.clear();
        empty.logical = 0;
        assert!(decode(&sign(empty), 64).is_err());
        let mut cross = Batch::default();
        let (mut s_first, mut buf) = (None, Vec::new());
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
