//! Unbounded, internally sharded, `mmap`-backed v0.7.0 inverted index snapshot (`ZMPS0002`).
//!
//! Layout:
//! - 28-byte header (`MAGIC = "ZMPS0002"`, `through`, `prefix_crc`, `label_count`,
//!   `shard_count`, `header_crc32`).
//! - Label table: per-label name, value count, shard span, and run-optimized per-label
//!   presence `RoaringBitmap` (`name_postings`).
//! - Shard directory: `(label_idx, value_count, offset, len, crc32)` per shard
//!   (each shard holds up to `SHARD_VALUES` values in strict lexicographical order).
//! - 4-byte `dir_crc32` authenticating the entire label table and shard directory.
//! - Shard payloads: each encodes `(val_id: u32, posting_len: u32, posting_bytes)` for
//!   compact disk size (~3–4x smaller than repeating strings) and parallel Rayon CRC
//!   verification + parallel decode across all cores.
//!
//! No `MAX_PAIRS` or `MAX_BYTES` cliff — scales cleanly from tiny DBs to 10M+ series.
use super::arena::StringPool;
use super::keys::Keys;
use super::values::{LabelIndex, LabelValueEntry};
use super::{Catalog, NameId, Postings, SMALL_IDS, ValueId};
use crate::model::{MAX_SERIES, SeriesId};
use anyhow::{Context, Result, bail, ensure};
use hashbrown::HashTable;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::{io::Read, path::Path, sync::atomic::Ordering::Relaxed};

const MAGIC: &[u8; 8] = b"ZMPS0002";
const HEADER_LEN: usize = 28;
const SHARD_VALUES: usize = 16_384;
const SHARD_DIR_ENTRY_LEN: usize = 24;

#[inline(always)]
fn hash_u32(v: u32) -> u64 {
    (v as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// Read-only memory-mapped file backing for zero-copy `postings.idx` loading.
struct MmapBuf {
    ptr: *mut libc::c_void,
    len: usize,
}

// SAFETY: `MmapBuf` exclusively owns an immutable `PROT_READ | MAP_PRIVATE` mapping
// with no interior mutability. It is safe to share read-only slices across Rayon threads.
unsafe impl Send for MmapBuf {}
unsafe impl Sync for MmapBuf {}

impl MmapBuf {
    fn map_readonly(file: &std::fs::File, len: usize) -> Result<Self> {
        ensure!(len > 0, "cannot mmap empty file");
        use std::os::fd::AsRawFd;
        // SAFETY: `file` is a valid open file descriptor with length `len > 0`.
        // `PROT_READ | MAP_PRIVATE` creates a read-only private mapping valid for
        // `[ptr, ptr + len)` until unmapped in `Drop`.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error().into());
        }
        // Best-effort sequential read-ahead hint for cold restart.
        // SAFETY: `[ptr, ptr + len)` is the active mapping just returned by `mmap`.
        unsafe {
            let _ = libc::madvise(ptr, len, libc::MADV_WILLNEED);
        }
        Ok(Self { ptr, len })
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        // SAFETY: `ptr` is non-null, page-aligned, read-only, and valid for `len` bytes
        // for the entire lifetime of `self`.
        unsafe { std::slice::from_raw_parts(self.ptr as *const u8, self.len) }
    }
}

impl Drop for MmapBuf {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.len` come from a successful `libc::mmap` call
        // and are unmapped exactly once when `MmapBuf` drops.
        unsafe {
            let _ = libc::munmap(self.ptr, self.len);
        }
    }
}

pub struct IndexImage {
    pub through: usize,
    /// Populated by [`Catalog::index_image`] for writing to disk; empty when loaded
    /// zero-copy via `mmap` in [`IndexImage::open`].
    pub bytes: Vec<u8>,
    mmap: Option<MmapBuf>,
}

impl IndexImage {
    #[inline]
    fn data(&self) -> &[u8] {
        match &self.mmap {
            Some(m) => m.as_slice(),
            None => &self.bytes,
        }
    }
}

struct ParsedLabelHeader<'a> {
    name: &'a str,
    total_values: usize,
    first_shard: usize,
    num_shards: usize,
    name_bitmap_bytes: &'a [u8],
}

#[derive(Clone, Copy)]
struct ParsedShardDir {
    label_idx: usize,
    value_count: usize,
    offset: usize,
    len: usize,
    crc32: u32,
}

fn read_u32(input: &mut &[u8]) -> Result<u32> {
    let mut b = [0u8; 4];
    input.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}

fn read_u64(input: &mut &[u8]) -> Result<u64> {
    let mut b = [0u8; 8];
    input.read_exact(&mut b)?;
    Ok(u64::from_le_bytes(b))
}

fn read_text<'a>(input: &mut &'a [u8]) -> Result<&'a str> {
    let mut b = [0u8; 2];
    input.read_exact(&mut b)?;
    let n = u16::from_le_bytes(b) as usize;
    ensure!(n > 0 && n <= input.len(), "invalid index string");
    let (s, tail) = input.split_at(n);
    *input = tail;
    Ok(std::str::from_utf8(s)?)
}

fn read_slice<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    ensure!(n <= input.len(), "truncated index section");
    let (head, tail) = input.split_at(n);
    *input = tail;
    Ok(head)
}

struct ParsedDirectory<'a> {
    through: usize,
    prefix_crc: u32,
    labels: Vec<ParsedLabelHeader<'a>>,
    shards: Vec<ParsedShardDir>,
}

fn parse_directory(data: &[u8]) -> Result<ParsedDirectory<'_>> {
    ensure!(data.len() >= HEADER_LEN + 4, "invalid index length");
    ensure!(&data[..8] == MAGIC, "unknown index version");
    let header_crc = u32::from_le_bytes(data[24..28].try_into().unwrap());
    ensure!(
        crc32fast::hash(&data[..24]) == header_crc,
        "index header checksum mismatch"
    );
    let through = u32::from_le_bytes(data[8..12].try_into().unwrap()) as usize;
    ensure!(
        through > 0 && through <= MAX_SERIES,
        "invalid index prefix length"
    );
    let prefix_crc = u32::from_le_bytes(data[12..16].try_into().unwrap());
    let label_count = u32::from_le_bytes(data[16..20].try_into().unwrap()) as usize;
    let shard_count = u32::from_le_bytes(data[20..24].try_into().unwrap()) as usize;
    ensure!(label_count > 0 && shard_count > 0, "empty index");
    // Conservative sanity bound preventing bogus OOM allocations on corrupt headers.
    ensure!(
        shard_count <= data.len() / SHARD_DIR_ENTRY_LEN,
        "invalid shard directory count"
    );

    let mut cur = &data[HEADER_LEN..];
    let dir_start = HEADER_LEN;

    let mut labels = Vec::with_capacity(label_count.min(4096));
    let mut expected_shards = 0usize;
    for _ in 0..label_count {
        let name = read_text(&mut cur)?;
        let total_values = read_u32(&mut cur)? as usize;
        let first_shard = read_u32(&mut cur)? as usize;
        let num_shards = read_u32(&mut cur)? as usize;
        let bmp_len = read_u32(&mut cur)? as usize;
        let name_bitmap_bytes = read_slice(&mut cur, bmp_len)?;
        ensure!(
            total_values > 0 && num_shards > 0 && first_shard == expected_shards,
            "invalid label shard span"
        );
        expected_shards = expected_shards
            .checked_add(num_shards)
            .context("shard span overflow")?;
        labels.push(ParsedLabelHeader {
            name,
            total_values,
            first_shard,
            num_shards,
            name_bitmap_bytes,
        });
    }
    ensure!(expected_shards == shard_count, "shard count mismatch");

    let mut shards = Vec::with_capacity(shard_count);
    for _ in 0..shard_count {
        let label_idx = read_u32(&mut cur)? as usize;
        let value_count = read_u32(&mut cur)? as usize;
        let offset = usize::try_from(read_u64(&mut cur)?)?;
        let len = read_u32(&mut cur)? as usize;
        let crc32 = read_u32(&mut cur)?;
        ensure!(
            label_idx < label_count && value_count > 0,
            "invalid shard entry"
        );
        shards.push(ParsedShardDir {
            label_idx,
            value_count,
            offset,
            len,
            crc32,
        });
    }

    let dir_end = data.len() - cur.len();
    let dir_crc = read_u32(&mut cur)?;
    ensure!(
        crc32fast::hash(&data[dir_start..dir_end]) == dir_crc,
        "index directory checksum mismatch"
    );
    let payload_start = dir_end + 4;

    // Verify shards partition `[payload_start..data.len()]` with zero overlap or trailing garbage.
    let mut cursor = payload_start;
    for (label_idx, lh) in labels.iter().enumerate() {
        let mut sum_values = 0usize;
        for s in &shards[lh.first_shard..lh.first_shard + lh.num_shards] {
            ensure!(s.label_idx == label_idx, "shard label mismatch");
            ensure!(s.offset == cursor, "non-contiguous shard offset");
            let end = s.offset.checked_add(s.len).context("shard end overflow")?;
            ensure!(end <= data.len(), "shard extends past EOF");
            cursor = end;
            sum_values = sum_values
                .checked_add(s.value_count)
                .context("value count overflow")?;
        }
        ensure!(sum_values == lh.total_values, "label value count mismatch");
    }
    ensure!(cursor == data.len(), "trailing bytes in postings index");

    Ok(ParsedDirectory {
        through,
        prefix_crc,
        labels,
        shards,
    })
}

impl IndexImage {
    pub fn open(path: &Path) -> Option<Self> {
        let read = || -> Result<Self> {
            let file = std::fs::File::open(path)?;
            let size = usize::try_from(file.metadata()?.len())?;
            ensure!(size >= HEADER_LEN + 4, "invalid index length");

            let (bytes, mmap) = match MmapBuf::map_readonly(&file, size) {
                Ok(m) => (Vec::new(), Some(m)),
                Err(_) => {
                    let mut buf = vec![0u8; size];
                    (&file).read_exact(&mut buf)?;
                    (buf, None)
                }
            };
            let image = Self {
                through: 0,
                bytes,
                mmap,
            };
            let data = image.data();
            let dir = parse_directory(data)?;

            // Verify all shard CRCs in parallel across available cores.
            if dir.shards.len() >= 2 && data.len() >= 256 * 1024 {
                dir.shards.par_iter().try_for_each(|s| -> Result<()> {
                    let slice = &data[s.offset..s.offset + s.len];
                    ensure!(crc32fast::hash(slice) == s.crc32, "shard checksum mismatch");
                    Ok(())
                })?;
            } else {
                for s in &dir.shards {
                    let slice = &data[s.offset..s.offset + s.len];
                    ensure!(crc32fast::hash(slice) == s.crc32, "shard checksum mismatch");
                }
            }
            let through = dir.through;
            Ok(Self {
                through,
                bytes: image.bytes,
                mmap: image.mmap,
            })
        };
        if !path.exists() {
            return None;
        }
        read()
            .map_err(|e| tracing::warn!(%e, "will rebuild inverted index"))
            .ok()
    }

    pub(super) fn decode_prefix(
        self,
        keys: &Keys,
        names: &StringPool,
        values: &StringPool,
        prefix_crc: u32,
    ) -> Result<Vec<LabelIndex>> {
        ensure!(self.through <= keys.len(), "wrong index prefix length");
        let data = self.data();
        let ParsedDirectory {
            through,
            prefix_crc: saved_crc,
            labels,
            shards,
        } = parse_directory(data)?;
        ensure!(through == self.through, "inconsistent index prefix");
        ensure!(saved_crc == prefix_crc, "dictionary prefix differs");

        // Resolve each label's NameId & verify its presence bitmap.
        let mut label_nids = Vec::with_capacity(labels.len());
        let mut seen_nids = vec![false; names.len()];
        let mut label_bitmaps = Vec::with_capacity(labels.len());
        for lh in &labels {
            let nid = names
                .get(lh.name)
                .with_context(|| format!("unknown label name in index: {}", lh.name))?;
            ensure!(!seen_nids[nid as usize], "duplicate label name in index");
            seen_nids[nid as usize] = true;
            let mut bmp_slice = lh.name_bitmap_bytes;
            let bmp = RoaringBitmap::deserialize_from(&mut bmp_slice)?;
            ensure!(
                bmp_slice.is_empty()
                    && !bmp.is_empty()
                    && bmp.max().is_some_and(|id| (id as usize) < through),
                "invalid label presence bitmap"
            );
            label_nids.push(nid);
            label_bitmaps.push(bmp);
        }

        // Decode and validate all shards in parallel.
        let decode_shard = |s: &ParsedShardDir| -> Result<Vec<LabelValueEntry>> {
            let nid = label_nids[s.label_idx];
            let mut input = &data[s.offset..s.offset + s.len];
            let mut entries = Vec::with_capacity(s.value_count);
            let mut prev_bytes: Option<&[u8]> = None;
            for _ in 0..s.value_count {
                let vid = read_u32(&mut input)?;
                ensure!((vid as usize) < values.len(), "value id out of bounds");
                let cur_bytes = values.get_bytes(vid);
                if let Some(prev) = prev_bytes {
                    ensure!(prev < cur_bytes, "unsorted or duplicate shard value");
                }
                prev_bytes = Some(cur_bytes);

                let len = read_u32(&mut input)? as usize;
                ensure!((1..=through).contains(&len), "invalid posting length");
                let (first, many) = if len == 1 {
                    let id = read_u32(&mut input)?;
                    ensure!((id as usize) < through, "invalid singleton posting");
                    (id, None)
                } else if len <= SMALL_IDS {
                    let mut ids = Vec::with_capacity(len);
                    for _ in 0..len {
                        let id = read_u32(&mut input)?;
                        ensure!(
                            (id as usize) < through && ids.last().is_none_or(|&p| p < id),
                            "invalid posting order"
                        );
                        ids.push(id);
                    }
                    let first = ids[0];
                    (first, Some(Box::new(Postings::Small(ids))))
                } else {
                    let bitmap = RoaringBitmap::deserialize_from(&mut input)?;
                    ensure!(
                        bitmap.len() == len as u64
                            && bitmap.max().is_some_and(|id| (id as usize) < through),
                        "invalid posting bitmap"
                    );
                    let first = bitmap.min().context("empty posting bitmap")?;
                    (first, Some(Box::new(Postings::Large(Box::new(bitmap)))))
                };
                // Validate against authoritative canonical dictionary key.
                ensure!(
                    keys.label_value_id(first, nid) == Some(vid),
                    "posting does not match dictionary label"
                );
                entries.push(LabelValueEntry {
                    val_id: vid,
                    first,
                    many,
                });
            }
            ensure!(input.is_empty(), "trailing bytes in index shard");
            Ok(entries)
        };

        let decoded_shards: Vec<Vec<LabelValueEntry>> =
            if shards.len() >= 2 && self.through >= 1_024 {
                shards
                    .par_iter()
                    .map(decode_shard)
                    .collect::<Result<Vec<_>>>()?
            } else {
                shards
                    .iter()
                    .map(decode_shard)
                    .collect::<Result<Vec<_>>>()?
            };

        // Group decoded shards by label and assemble LabelIndex instances in parallel.
        let mut per_label_shards: Vec<Vec<Vec<LabelValueEntry>>> =
            (0..labels.len()).map(|_| Vec::new()).collect();
        for (shard_meta, shard_entries) in shards.iter().zip(decoded_shards) {
            per_label_shards[shard_meta.label_idx].push(shard_entries);
        }

        let assemble_label = |(idx, (lh, shard_vecs, bmp)): (
            usize,
            (
                &ParsedLabelHeader<'_>,
                Vec<Vec<LabelValueEntry>>,
                RoaringBitmap,
            ),
        )|
         -> Result<(NameId, LabelIndex)> {
            let nid = label_nids[idx];
            let mut entries = if shard_vecs.len() == 1 {
                shard_vecs.into_iter().next().unwrap()
            } else {
                let mut combined = Vec::with_capacity(lh.total_values);
                let mut prev_last: Option<&[u8]> = None;
                for part in shard_vecs {
                    if let Some(first_e) = part.first() {
                        if let Some(prev) = prev_last {
                            ensure!(
                                prev < values.get_bytes(first_e.val_id),
                                "cross-shard order violation"
                            );
                        }
                        prev_last = Some(values.get_bytes(part.last().unwrap().val_id));
                    }
                    combined.extend(part);
                }
                combined
            };
            entries.shrink_to_fit();
            let mut by_val = HashTable::with_capacity(entries.len());
            for (slot, e) in entries.iter().enumerate() {
                let h = hash_u32(e.val_id);
                if by_val
                    .find(h, |&existing| entries[existing as usize].val_id == e.val_id)
                    .is_some()
                {
                    bail!("duplicate label value across shards");
                }
                by_val.insert_unique(h, slot as u32, |&s| hash_u32(entries[s as usize].val_id));
            }
            Ok((nid, LabelIndex::from_restored_sorted(entries, by_val, bmp)))
        };

        let label_work: Vec<_> = labels
            .iter()
            .zip(per_label_shards)
            .zip(label_bitmaps)
            .enumerate()
            .map(|(i, ((lh, sv), bmp))| (i, (lh, sv, bmp)))
            .collect();

        let built: Vec<(NameId, LabelIndex)> = if label_work.len() >= 2 && self.through >= 1_024 {
            label_work
                .into_par_iter()
                .map(assemble_label)
                .collect::<Result<Vec<_>>>()?
        } else {
            label_work
                .into_iter()
                .map(assemble_label)
                .collect::<Result<Vec<_>>>()?
        };

        let mut postings: Vec<LabelIndex> =
            (0..names.len()).map(|_| LabelIndex::default()).collect();
        for (nid, label_idx) in built {
            postings[nid as usize] = label_idx;
        }

        let metric_nid = names
            .get(crate::model::NAME)
            .context("missing metric names")?;
        let metric_total: usize = postings[metric_nid as usize]
            .entries()
            .iter()
            .map(LabelValueEntry::posting_len)
            .sum();
        ensure!(metric_total == through, "incomplete inverted index");

        Ok(postings)
    }

    pub fn restore(self, cat: &mut Catalog) {
        let prefix_crc = cat.key_crc.clone().finalize();
        if self.through != cat.len() {
            tracing::warn!(
                through = self.through,
                len = cat.len(),
                "wrong index prefix length, will rebuild inverted index"
            );
            return;
        }
        match self.decode_prefix(&cat.keys, &cat.names, &cat.values, prefix_crc) {
            Ok(postings) => {
                cat.postings = postings;
                cat.indexed_on_open = cat.len();
                cat.index_attempt.store(cat.len(), Relaxed);
            }
            Err(e) => tracing::warn!(%e, "will rebuild inverted index"),
        }
    }
}

impl Catalog {
    pub fn indexed_on_open(&self) -> usize {
        self.indexed_on_open
    }

    pub fn finish_recovery(&mut self) {
        let start = self.indexed_on_open;
        let end = self.len();
        if start >= end {
            return;
        }
        let delta = end - start;
        let num_names = self.names.len();
        // Ensure `self.postings` has a slot for every interned label name.
        if self.postings.len() < num_names {
            self.postings.resize_with(num_names, LabelIndex::default);
        }
        if delta < 4_096 || num_names == 0 {
            for i in start..end {
                self.index_existing_key(i as SeriesId);
            }
            return;
        }
        // Parallel rebuild for large unindexed tails or cold rebuilds without postings.idx:
        // Phase 1: Parallel extraction of `(vid, series_id)` per label across ordered chunks.
        let threads = rayon::current_num_threads().max(1);
        let chunk_size = (delta / (threads * 2)).max(2_048);
        let num_chunks = delta.div_ceil(chunk_size);
        let keys = &self.keys;
        let chunk_buckets: Vec<Vec<Vec<(ValueId, SeriesId)>>> = (0..num_chunks)
            .into_par_iter()
            .map(|c| {
                let lo = start + c * chunk_size;
                let hi = (lo + chunk_size).min(end);
                let mut local: Vec<Vec<(ValueId, SeriesId)>> =
                    (0..num_names).map(|_| Vec::new()).collect();
                for i in lo..hi {
                    let id = i as SeriesId;
                    keys.for_each_pair(id, |nid, vid| {
                        local[nid as usize].push((vid, id));
                    });
                }
                local
            })
            .collect();

        // Phase 2: Parallel per-label insertion in ascending chunk order (strictly sorted SeriesIds).
        self.postings
            .par_iter_mut()
            .enumerate()
            .for_each(|(nid, label_idx)| {
                for chunk in &chunk_buckets {
                    for &(vid, id) in &chunk[nid] {
                        label_idx.push(id, vid, false);
                    }
                }
            });
    }

    pub fn index_image(&self) -> Result<Option<IndexImage>> {
        let last = self.index_attempt.load(Relaxed);
        let through = self.len();
        if through == 0 || (last != 0 && through.saturating_sub(last) < (last / 8).max(1024)) {
            return Ok(None);
        }
        self.index_attempt.store(through, Relaxed);

        // Collect all non-empty labels in sorted name order.
        let active_nids: Vec<NameId> = self
            .name_order
            .iter()
            .copied()
            .filter(|&nid| !self.postings[nid as usize].is_empty())
            .collect();
        if active_nids.is_empty() {
            return Ok(None);
        }

        // Prepare sorted slot snapshots and run-optimized presence bitmaps per label (in parallel).
        struct LabelPlan {
            nid: NameId,
            sorted_slots: Vec<u32>,
            name_bmp_bytes: Vec<u8>,
            first_shard: usize,
            num_shards: usize,
        }
        let mut label_plans: Vec<LabelPlan> = if active_nids.len() >= 2 && through >= 1_024 {
            active_nids
                .par_iter()
                .map(|&nid| -> Result<LabelPlan> {
                    let li = &self.postings[nid as usize];
                    let sorted_slots = li.sorted_slots_snapshot(&self.values);
                    let mut bmp = li.name_postings().clone();
                    bmp.optimize();
                    let mut name_bmp_bytes = Vec::with_capacity(bmp.serialized_size());
                    bmp.serialize_into(&mut name_bmp_bytes)?;
                    let num_shards = sorted_slots.len().div_ceil(SHARD_VALUES);
                    Ok(LabelPlan {
                        nid,
                        sorted_slots,
                        name_bmp_bytes,
                        first_shard: 0,
                        num_shards,
                    })
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            active_nids
                .iter()
                .map(|&nid| -> Result<LabelPlan> {
                    let li = &self.postings[nid as usize];
                    let sorted_slots = li.sorted_slots_snapshot(&self.values);
                    let mut bmp = li.name_postings().clone();
                    bmp.optimize();
                    let mut name_bmp_bytes = Vec::with_capacity(bmp.serialized_size());
                    bmp.serialize_into(&mut name_bmp_bytes)?;
                    let num_shards = sorted_slots.len().div_ceil(SHARD_VALUES);
                    Ok(LabelPlan {
                        nid,
                        sorted_slots,
                        name_bmp_bytes,
                        first_shard: 0,
                        num_shards,
                    })
                })
                .collect::<Result<Vec<_>>>()?
        };

        struct ShardSpec {
            label_idx: usize,
            nid: NameId,
            start: usize,
            end: usize,
        }
        let mut shard_specs: Vec<ShardSpec> = Vec::new();
        for (label_idx, lp) in label_plans.iter_mut().enumerate() {
            lp.first_shard = shard_specs.len();
            let total = lp.sorted_slots.len();
            let mut off = 0usize;
            while off < total {
                let end = (off + SHARD_VALUES).min(total);
                shard_specs.push(ShardSpec {
                    label_idx,
                    nid: lp.nid,
                    start: off,
                    end,
                });
                off = end;
            }
            debug_assert_eq!(shard_specs.len() - lp.first_shard, lp.num_shards);
        }

        // Serialize each shard payload + CRC32 in parallel.
        let encode_shard = |spec: &ShardSpec| -> Result<(Vec<u8>, u32)> {
            let li = &self.postings[spec.nid as usize];
            let entries = li.entries();
            let slots = &label_plans[spec.label_idx].sorted_slots[spec.start..spec.end];
            let mut out = Vec::with_capacity(slots.len() * 16);
            for &slot in slots {
                let e = &entries[slot as usize];
                out.extend_from_slice(&e.val_id.to_le_bytes());
                match e.many.as_deref() {
                    None => {
                        out.extend_from_slice(&1u32.to_le_bytes());
                        out.extend_from_slice(&e.first.to_le_bytes());
                    }
                    Some(Postings::One(id)) => {
                        out.extend_from_slice(&1u32.to_le_bytes());
                        out.extend_from_slice(&id.to_le_bytes());
                    }
                    Some(Postings::Small(ids)) => {
                        out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
                        for &id in ids {
                            out.extend_from_slice(&id.to_le_bytes());
                        }
                    }
                    Some(Postings::Large(bitmap)) => {
                        out.extend_from_slice(&(bitmap.len() as u32).to_le_bytes());
                        bitmap.serialize_into(&mut out)?;
                    }
                }
            }
            let crc = crc32fast::hash(&out);
            Ok((out, crc))
        };

        let encoded_shards: Vec<(Vec<u8>, u32)> = if shard_specs.len() >= 2 && through >= 1_024 {
            shard_specs
                .par_iter()
                .map(encode_shard)
                .collect::<Result<Vec<_>>>()?
        } else {
            shard_specs
                .iter()
                .map(encode_shard)
                .collect::<Result<Vec<_>>>()?
        };

        // Compute exact directory size so shard file offsets can be written in one pass.
        let mut label_table_len = 0usize;
        for lp in &label_plans {
            let name = self.names.get_bytes(lp.nid);
            label_table_len += 2 + name.len() + 16 + lp.name_bmp_bytes.len();
        }
        let shard_dir_len = shard_specs.len() * SHARD_DIR_ENTRY_LEN;
        let payload_start = HEADER_LEN + label_table_len + shard_dir_len + 4;
        let total_payload: usize = encoded_shards.iter().map(|(b, _)| b.len()).sum();

        let mut bytes = Vec::with_capacity(payload_start + total_payload);
        // Header (24 bytes + 4-byte header CRC32).
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(through as u32).to_le_bytes());
        bytes.extend_from_slice(&self.key_crc.clone().finalize().to_le_bytes());
        bytes.extend_from_slice(&(label_plans.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(shard_specs.len() as u32).to_le_bytes());
        let header_crc = crc32fast::hash(&bytes[..24]);
        bytes.extend_from_slice(&header_crc.to_le_bytes());

        // Label table.
        for lp in &label_plans {
            let name = self.names.get_bytes(lp.nid);
            bytes.extend_from_slice(&(name.len() as u16).to_le_bytes());
            bytes.extend_from_slice(name);
            bytes.extend_from_slice(&(lp.sorted_slots.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&(lp.first_shard as u32).to_le_bytes());
            bytes.extend_from_slice(&(lp.num_shards as u32).to_le_bytes());
            bytes.extend_from_slice(&(lp.name_bmp_bytes.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&lp.name_bmp_bytes);
        }

        // Shard directory.
        let mut cursor = payload_start;
        for (spec, (payload, crc)) in shard_specs.iter().zip(&encoded_shards) {
            bytes.extend_from_slice(&(spec.label_idx as u32).to_le_bytes());
            bytes.extend_from_slice(&((spec.end - spec.start) as u32).to_le_bytes());
            bytes.extend_from_slice(&(cursor as u64).to_le_bytes());
            bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&crc.to_le_bytes());
            cursor += payload.len();
        }
        let dir_crc = crc32fast::hash(&bytes[HEADER_LEN..]);
        bytes.extend_from_slice(&dir_crc.to_le_bytes());
        debug_assert_eq!(bytes.len(), payload_start);

        // Shard payloads.
        for (payload, _) in encoded_shards {
            bytes.extend_from_slice(&payload);
        }

        Ok(Some(IndexImage {
            through,
            bytes,
            mmap: None,
        }))
    }
}
