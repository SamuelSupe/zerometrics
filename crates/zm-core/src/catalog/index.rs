//! Unbounded, internally sharded, `mmap`-backed v0.7.0 inverted index & catalog snapshot (`ZMPS0003`).
//!
//! Layout:
//! - 40-byte header (`MAGIC = "ZMPS0003"`, `through`, `prefix_crc`, `label_count`,
//!   `shard_count`, `catalog_offset`, `catalog_len`, `header_crc32`).
//! - Directory (authenticated by `dir_crc32`):
//!   - Label table: per-label name, value count, shard span, persisted trigram section span
//!     & CRC32, and per-label presence `RoaringBitmap` (`name_postings`, run-optimized on disk
//!     and uncompressed on load so `Q92` avoids `IntervalStore::is_disjoint_bitmap`).
//!   - Shard directory: `(label_idx, value_count, offset, len, crc32)` per shard.
//!   - Catalog snapshot CRC32 (`catalog_crc32`).
//! - Shard payloads: each holds `[value_count: u32][val_ids: [u32; C]][posting_meta: [u32; C]][many_blob]`
//!   where `posting_meta` stores singleton `SeriesId` inline (high bit 0, 8B/entry total) or
//!   `0x8000_0000 | blob_offset` for multi-series postings. Enables O(1) random slot access,
//!   O(log V) `mmap` binary search, and zero-startup-decode lazy `mmap` posting shards!
//! - Trigram sections (`V > TRIGRAM_THRESHOLD`): sorted-directory `MmapTrigram` sections loaded
//!   in O(1) with zero cold-query trigram rebuild.
//! - Chunked-LZ4 `CatalogSnapshot` (`names` + `values` + `keys`): enables millisecond cold
//!   restart via [`IndexImage::decode_catalog_speculative`] / [`IndexImage::restore_catalog`]
//!   without sequentially re-parsing `series.log`.
use super::arena::StringPool;
use super::keys::Keys;
use super::trigram::{MmapTrigram, TRIGRAM_THRESHOLD};
use super::values::{LabelIndex, LabelValueEntry, LazyMmapLabel};
use super::{Catalog, ID_SHARDS, NameId, Postings, SMALL_IDS, ValueId, id_shard_index};
use crate::model::{MAX_SERIES, SeriesId};
use anyhow::{Context, Result, bail, ensure};
use hashbrown::{HashTable, hash_table::Entry};
use rayon::prelude::*;
use roaring::RoaringBitmap;
use std::{io::Read, path::Path, sync::Arc, sync::atomic::Ordering::Relaxed};

const MAGIC: &[u8; 8] = b"ZMPS0003";
const HEADER_LEN: usize = 40;
const SHARD_VALUES: usize = 16_384;
const SHARD_DIR_ENTRY_LEN: usize = 24;
const LZ4_CHUNK_BYTES: usize = 1 << 20;
const NON_SINGLETON_FLAG: u32 = 0x8000_0000;

/// Threshold above which restored labels stay lazily `mmap`-backed on startup rather
/// than hydrating all posting lists & hash tables eagerly.
const LAZY_LABEL_THRESHOLD: usize = TRIGRAM_THRESHOLD;

#[inline(always)]
fn hash_u32(v: u32) -> u64 {
    (v as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

/// Read-only memory-mapped file backing for zero-copy `postings.idx` loading.
pub(super) struct MmapBuf {
    ptr: *mut libc::c_void,
    len: usize,
}

// SAFETY: `MmapBuf` exclusively owns an immutable `PROT_READ | MAP_PRIVATE` mapping
// with no interior mutability. Safe to share read-only slices across threads.
unsafe impl Send for MmapBuf {}
unsafe impl Sync for MmapBuf {}

impl MmapBuf {
    fn map_readonly(file: &std::fs::File, len: usize) -> Result<Self> {
        ensure!(len > 0, "cannot mmap empty file");
        use std::os::fd::AsRawFd;
        // SAFETY: `file` is a valid open descriptor with length `len > 0`.
        // `PROT_READ | MAP_PRIVATE` creates an immutable mapping valid for `[ptr, ptr+len)`.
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
        // Best-effort read-ahead hint for directory/CRC scan.
        // SAFETY: `[ptr, ptr + len)` is the active mapping returned by `mmap`.
        unsafe {
            let _ = libc::madvise(ptr, len, libc::MADV_WILLNEED);
        }
        Ok(Self { ptr, len })
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        // SAFETY: `ptr` is non-null, page-aligned, read-only, and valid for `len` bytes.
        unsafe { std::slice::from_raw_parts(self.ptr as *const u8, self.len) }
    }
}

impl Drop for MmapBuf {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.len` came from a successful `libc::mmap` call.
        unsafe {
            let _ = libc::munmap(self.ptr, self.len);
        }
    }
}

/// Shared read-only backing shared by `IndexImage`, `LazyMmapLabel`, and `MmapTrigram`.
pub(super) enum IndexBacking {
    Mmap(MmapBuf),
    Owned(Vec<u8>),
}

impl IndexBacking {
    #[inline]
    pub(super) fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mmap(m) => m.as_slice(),
            Self::Owned(v) => v.as_slice(),
        }
    }
}

/// Metadata for a single lazy `mmap` posting shard.
#[derive(Clone, Copy)]
pub(super) struct LazyShardRef {
    pub(super) offset: usize,
    pub(super) len: usize,
    pub(super) value_count: usize,
    pub(super) base_slot: usize,
    pub(super) through: usize,
}

impl LazyShardRef {
    #[inline]
    pub(super) fn val_id(&self, data: &[u8], local: usize) -> ValueId {
        let pos = self.offset + 4 + local * 4;
        u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap())
    }

    #[inline]
    pub(super) fn posting_meta(&self, data: &[u8], local: usize) -> u32 {
        let pos = self.offset + 4 + self.value_count * 4 + local * 4;
        u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap())
    }

    #[inline]
    pub(super) fn blob_base(&self) -> usize {
        self.offset + 4 + self.value_count * 8
    }

    #[inline]
    pub(super) fn posting_len(&self, data: &[u8], local: usize) -> usize {
        let meta = self.posting_meta(data, local);
        if (meta & NON_SINGLETON_FLAG) == 0 {
            1
        } else {
            let pos = self.blob_base() + (meta & !NON_SINGLETON_FLAG) as usize;
            u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize
        }
    }
}

pub(super) fn decode_shard_entry(
    data: &[u8],
    sh: &LazyShardRef,
    local: usize,
) -> Result<(SeriesId, Option<Postings>)> {
    let meta = sh.posting_meta(data, local);
    if (meta & NON_SINGLETON_FLAG) == 0 {
        ensure!((meta as usize) < sh.through, "invalid singleton posting");
        return Ok((meta, None));
    }
    let blob_off = (meta & !NON_SINGLETON_FLAG) as usize;
    let start = sh
        .blob_base()
        .checked_add(blob_off)
        .context("shard blob offset overflow")?;
    let end = sh.offset + sh.len;
    ensure!(start + 4 <= end, "truncated shard posting entry");
    let mut input = &data[start..end];
    let len = read_u32(&mut input)? as usize;
    ensure!(
        len >= 2 && len <= sh.through,
        "invalid shard posting length"
    );
    if len <= SMALL_IDS {
        let mut ids = Vec::with_capacity(len);
        for _ in 0..len {
            let id = read_u32(&mut input)?;
            ensure!(
                (id as usize) < sh.through && ids.last().is_none_or(|&p| p < id),
                "invalid shard posting order"
            );
            ids.push(id);
        }
        let first = ids[0];
        Ok((first, Some(Postings::Small(ids))))
    } else {
        let mut bitmap = RoaringBitmap::deserialize_from(&mut input)?;
        ensure!(
            bitmap.len() == len as u64 && bitmap.max().is_some_and(|id| (id as usize) < sh.through),
            "invalid shard posting bitmap"
        );
        bitmap.remove_run_compression();
        let first = bitmap.min().context("empty posting bitmap")?;
        Ok((first, Some(Postings::Large(Box::new(bitmap)))))
    }
}

pub(super) fn decode_shard_posting(
    data: &[u8],
    sh: &LazyShardRef,
    local: usize,
) -> Result<Postings> {
    let (first, many) = decode_shard_entry(data, sh, local)?;
    Ok(many.unwrap_or(Postings::One(first)))
}

pub struct IndexImage {
    pub through: usize,
    /// Populated by [`Catalog::index_image`] for writing to disk; empty when loaded
    /// zero-copy via `mmap` in [`IndexImage::open`].
    pub bytes: Vec<u8>,
    backing: Option<Arc<IndexBacking>>,
    prefix_crc: u32,
    has_catalog: bool,
}

impl IndexImage {
    fn into_backing(self) -> Arc<IndexBacking> {
        match self.backing {
            Some(b) => b,
            None => Arc::new(IndexBacking::Owned(self.bytes)),
        }
    }

    /// The `key_crc` digest of keys `0..self.through` embedded in this index image.
    #[inline]
    pub fn prefix_crc(&self) -> u32 {
        self.prefix_crc
    }

    /// True if this image contains an embedded LZ4-compressed `CatalogSnapshot` for
    /// fast cold restart without sequentially re-parsing `series.log`.
    #[inline]
    pub fn has_catalog_snapshot(&self) -> bool {
        self.has_catalog
    }
}

struct ParsedLabelHeader<'a> {
    name: &'a str,
    total_values: usize,
    first_shard: usize,
    num_shards: usize,
    trigram_offset: usize,
    trigram_len: usize,
    trigram_crc32: u32,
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

struct ParsedDirectory<'a> {
    through: usize,
    prefix_crc: u32,
    labels: Vec<ParsedLabelHeader<'a>>,
    shards: Vec<ParsedShardDir>,
    catalog_offset: usize,
    catalog_len: usize,
    catalog_crc32: u32,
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

fn parse_directory(data: &[u8]) -> Result<ParsedDirectory<'_>> {
    ensure!(data.len() >= HEADER_LEN + 8, "invalid index length");
    ensure!(&data[..8] == MAGIC, "unknown index version");
    let header_crc = u32::from_le_bytes(data[36..40].try_into().unwrap());
    ensure!(
        crc32fast::hash(&data[..36]) == header_crc,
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
    let catalog_offset = usize::try_from(u64::from_le_bytes(data[24..32].try_into().unwrap()))?;
    let catalog_len = u32::from_le_bytes(data[32..36].try_into().unwrap()) as usize;
    ensure!(label_count > 0 && shard_count > 0, "empty index");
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
        let trigram_offset = usize::try_from(read_u64(&mut cur)?)?;
        let trigram_len = read_u32(&mut cur)? as usize;
        let trigram_crc32 = read_u32(&mut cur)?;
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
            trigram_offset,
            trigram_len,
            trigram_crc32,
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
    let catalog_crc32 = read_u32(&mut cur)?;

    let dir_end = data.len() - cur.len();
    let dir_crc = read_u32(&mut cur)?;
    ensure!(
        crc32fast::hash(&data[dir_start..dir_end]) == dir_crc,
        "index directory checksum mismatch"
    );
    let payload_start = dir_end + 4;

    // Verify contiguous partition: [shards][trigrams][catalog_snapshot] == [payload_start..EOF].
    let mut cursor = payload_start;
    for (label_idx, lh) in labels.iter().enumerate() {
        let mut sum_values = 0usize;
        for s in &shards[lh.first_shard..lh.first_shard + lh.num_shards] {
            ensure!(s.label_idx == label_idx, "shard label mismatch");
            ensure!(s.offset == cursor, "non-contiguous shard offset");
            let min_len = 4usize
                .checked_add(s.value_count.checked_mul(8).context("shard len overflow")?)
                .context("shard len overflow")?;
            ensure!(s.len >= min_len, "truncated shard payload");
            let end = s.offset.checked_add(s.len).context("shard end overflow")?;
            ensure!(end <= data.len(), "shard extends past EOF");
            cursor = end;
            sum_values = sum_values
                .checked_add(s.value_count)
                .context("value count overflow")?;
        }
        ensure!(sum_values == lh.total_values, "label value count mismatch");
    }
    for lh in &labels {
        if lh.trigram_len > 0 {
            ensure!(lh.trigram_offset == cursor, "non-contiguous trigram offset");
            let end = lh
                .trigram_offset
                .checked_add(lh.trigram_len)
                .context("trigram end overflow")?;
            ensure!(end <= data.len(), "trigram section extends past EOF");
            cursor = end;
        } else {
            ensure!(lh.trigram_offset == 0, "unexpected trigram offset");
        }
    }
    if catalog_len > 0 {
        ensure!(catalog_offset == cursor, "non-contiguous catalog offset");
        let end = catalog_offset
            .checked_add(catalog_len)
            .context("catalog end overflow")?;
        ensure!(end <= data.len(), "catalog snapshot extends past EOF");
        cursor = end;
    } else {
        ensure!(catalog_offset == 0, "unexpected catalog offset");
    }
    ensure!(cursor == data.len(), "trailing bytes in postings index");

    Ok(ParsedDirectory {
        through,
        prefix_crc,
        labels,
        shards,
        catalog_offset,
        catalog_len,
        catalog_crc32,
    })
}

/// Compress a raw byte buffer into parallel-decompressible 1 MiB LZ4 chunks.
fn compress_chunked_lz4(raw: &[u8]) -> Vec<u8> {
    if raw.is_empty() {
        return 0u32.to_le_bytes().to_vec();
    }
    let chunks: Vec<&[u8]> = raw.chunks(LZ4_CHUNK_BYTES).collect();
    let compressed: Vec<(u32, Vec<u8>)> = if chunks.len() >= 2 {
        chunks
            .par_iter()
            .map(|c| (c.len() as u32, lz4_flex::block::compress(c)))
            .collect()
    } else {
        chunks
            .iter()
            .map(|c| (c.len() as u32, lz4_flex::block::compress(c)))
            .collect()
    };
    let payload_len: usize = compressed.iter().map(|(_, b)| b.len()).sum();
    let mut out = Vec::with_capacity(4 + compressed.len() * 8 + payload_len);
    out.extend_from_slice(&(compressed.len() as u32).to_le_bytes());
    for (orig_len, buf) in &compressed {
        out.extend_from_slice(&orig_len.to_le_bytes());
        out.extend_from_slice(&(buf.len() as u32).to_le_bytes());
    }
    for (_, buf) in compressed {
        out.extend_from_slice(&buf);
    }
    out
}

/// Decompress a chunked LZ4 buffer in parallel across all available cores.
fn decompress_chunked_lz4(input: &mut &[u8]) -> Result<Vec<u8>> {
    let num_chunks = read_u32(input)? as usize;
    if num_chunks == 0 {
        return Ok(Vec::new());
    }
    ensure!(num_chunks <= input.len() / 8, "invalid LZ4 chunk count");
    let mut meta = Vec::with_capacity(num_chunks);
    let mut total_uncompressed = 0usize;
    for _ in 0..num_chunks {
        let orig_len = read_u32(input)? as usize;
        let comp_len = read_u32(input)? as usize;
        ensure!(orig_len <= LZ4_CHUNK_BYTES, "oversized LZ4 chunk");
        total_uncompressed = total_uncompressed
            .checked_add(orig_len)
            .context("decompressed size overflow")?;
        meta.push((orig_len, comp_len));
    }
    let mut slices = Vec::with_capacity(num_chunks);
    for &(orig_len, comp_len) in &meta {
        let s = read_slice(input, comp_len)?;
        slices.push((orig_len, s));
    }
    if slices.len() >= 2 {
        let parts: Vec<Vec<u8>> = slices
            .par_iter()
            .map(|&(orig_len, comp)| -> Result<Vec<u8>> {
                let mut buf = vec![0u8; orig_len];
                let n = lz4_flex::block::decompress_into(comp, &mut buf)?;
                ensure!(n == orig_len, "short LZ4 chunk");
                Ok(buf)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::with_capacity(total_uncompressed);
        for p in parts {
            out.extend_from_slice(&p);
        }
        Ok(out)
    } else {
        let mut out = Vec::with_capacity(total_uncompressed);
        for (orig_len, comp) in slices {
            let start = out.len();
            out.resize(start + orig_len, 0);
            let n = lz4_flex::block::decompress_into(comp, &mut out[start..])?;
            ensure!(n == orig_len, "short LZ4 chunk");
        }
        Ok(out)
    }
}

fn serialize_catalog_snapshot(cat: &Catalog, through: usize) -> Result<Vec<u8>> {
    let (name_lens, name_raw) = cat.names.serialize_snapshot(cat.names.len());
    let (val_lens, val_raw) = cat.values.serialize_snapshot(cat.values.len());
    let (key_lens, key_raw) = cat.keys.serialize_snapshot(through)?;

    // Compress the 4 large buffers in parallel.
    let ((c_val_lens, c_val_raw), (c_key_lens, c_key_raw)) = rayon::join(
        || {
            rayon::join(
                || compress_chunked_lz4(&val_lens),
                || compress_chunked_lz4(&val_raw),
            )
        },
        || {
            rayon::join(
                || compress_chunked_lz4(&key_lens),
                || compress_chunked_lz4(&key_raw),
            )
        },
    );

    let mut out = Vec::with_capacity(
        16 + name_lens.len()
            + name_raw.len()
            + c_val_lens.len()
            + c_val_raw.len()
            + c_key_lens.len()
            + c_key_raw.len(),
    );
    out.extend_from_slice(&(name_lens.len() as u32).to_le_bytes());
    out.extend_from_slice(&(name_raw.len() as u32).to_le_bytes());
    out.extend_from_slice(&name_lens);
    out.extend_from_slice(&name_raw);
    out.extend_from_slice(&c_val_lens);
    out.extend_from_slice(&c_val_raw);
    out.extend_from_slice(&c_key_lens);
    out.extend_from_slice(&c_key_raw);
    Ok(out)
}

impl IndexImage {
    pub fn open(path: &Path) -> Option<Self> {
        let read = || -> Result<Self> {
            let file = std::fs::File::open(path)?;
            let size = usize::try_from(file.metadata()?.len())?;
            ensure!(size >= HEADER_LEN + 8, "invalid index length");

            let backing = match MmapBuf::map_readonly(&file, size) {
                Ok(m) => Arc::new(IndexBacking::Mmap(m)),
                Err(_) => {
                    let mut buf = vec![0u8; size];
                    (&file).read_exact(&mut buf)?;
                    Arc::new(IndexBacking::Owned(buf))
                }
            };
            let data = backing.as_slice();
            let dir = parse_directory(data)?;

            // Collect all (offset, len, crc32) spans (shards + trigrams + catalog snapshot)
            // and verify every CRC32 in parallel across all cores.
            let mut crc_tasks: Vec<(usize, usize, u32)> =
                Vec::with_capacity(dir.shards.len() + dir.labels.len() + 1);
            for s in &dir.shards {
                crc_tasks.push((s.offset, s.len, s.crc32));
            }
            for lh in &dir.labels {
                if lh.trigram_len > 0 {
                    crc_tasks.push((lh.trigram_offset, lh.trigram_len, lh.trigram_crc32));
                }
            }
            if dir.catalog_len > 0 {
                crc_tasks.push((dir.catalog_offset, dir.catalog_len, dir.catalog_crc32));
            }
            if crc_tasks.len() >= 2 && data.len() >= 256 * 1024 {
                crc_tasks
                    .par_iter()
                    .try_for_each(|&(off, len, expected)| -> Result<()> {
                        ensure!(
                            crc32fast::hash(&data[off..off + len]) == expected,
                            "index payload checksum mismatch"
                        );
                        Ok(())
                    })?;
            } else {
                for &(off, len, expected) in &crc_tasks {
                    ensure!(
                        crc32fast::hash(&data[off..off + len]) == expected,
                        "index payload checksum mismatch"
                    );
                }
            }

            let through = dir.through;
            let prefix_crc = dir.prefix_crc;
            let has_catalog = dir.catalog_len > 0;
            Ok(Self {
                through,
                bytes: Vec::new(),
                backing: Some(backing),
                prefix_crc,
                has_catalog,
            })
        };
        if !path.exists() {
            return None;
        }
        read()
            .map_err(|e| tracing::warn!(%e, "will rebuild inverted index"))
            .ok()
    }

    fn build_postings_from_backing(
        backing: Arc<IndexBacking>,
        keys: &Keys,
        names: &StringPool,
        values: &StringPool,
        expected_prefix_crc: u32,
        expected_through: usize,
    ) -> Result<Vec<LabelIndex>> {
        ensure!(expected_through <= keys.len(), "wrong index prefix length");
        let data = backing.as_slice();
        let dir = parse_directory(data)?;
        ensure!(dir.through == expected_through, "inconsistent index prefix");
        ensure!(
            dir.prefix_crc == expected_prefix_crc,
            "dictionary prefix differs"
        );

        let mut label_nids = Vec::with_capacity(dir.labels.len());
        let mut seen_nids = vec![false; names.len()];
        let mut label_bitmaps = Vec::with_capacity(dir.labels.len());
        let mut label_trigrams = Vec::with_capacity(dir.labels.len());

        for lh in &dir.labels {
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
                    && bmp.max().is_some_and(|id| (id as usize) < dir.through),
                "invalid label presence bitmap"
            );
            let trigram_mmap = if lh.trigram_len > 0 {
                Some(MmapTrigram::from_backing(
                    backing.clone(),
                    lh.trigram_offset,
                    lh.trigram_len,
                    lh.total_values,
                )?)
            } else {
                None
            };
            label_nids.push(nid);
            label_bitmaps.push(bmp);
            label_trigrams.push(trigram_mmap);
        }

        // Build per-label LazyShardRefs and decide eager (low-card) vs lazy (high-card).
        let mut postings: Vec<LabelIndex> =
            (0..names.len()).map(|_| LabelIndex::default()).collect();
        let mut eager_jobs: Vec<(
            NameId,
            Vec<LazyShardRef>,
            RoaringBitmap,
            Option<MmapTrigram>,
        )> = Vec::new();
        let mut lazy_shards_to_validate: Vec<LazyShardRef> = Vec::new();

        for (((idx, lh), bmp), trigram_mmap) in dir
            .labels
            .iter()
            .enumerate()
            .zip(label_bitmaps)
            .zip(label_trigrams)
        {
            let nid = label_nids[idx];
            let mut base_slot = 0usize;
            let mut shard_refs = Vec::with_capacity(lh.num_shards);
            let mut prev_shard_last_vid: Option<ValueId> = None;
            for s in &dir.shards[lh.first_shard..lh.first_shard + lh.num_shards] {
                let sh = LazyShardRef {
                    offset: s.offset,
                    len: s.len,
                    value_count: s.value_count,
                    base_slot,
                    through: dir.through,
                };
                // Quick structural sanity check on shard header & boundary val_ids.
                let header_cnt =
                    u32::from_le_bytes(data[s.offset..s.offset + 4].try_into().unwrap()) as usize;
                ensure!(header_cnt == s.value_count, "shard value count mismatch");
                let first_vid = sh.val_id(data, 0);
                let last_vid = sh.val_id(data, s.value_count - 1);
                ensure!(
                    (first_vid as usize) < values.len() && (last_vid as usize) < values.len(),
                    "shard value id out of bounds"
                );
                if let Some(prev_last) = prev_shard_last_vid {
                    ensure!(
                        values.get_bytes(prev_last) < values.get_bytes(first_vid),
                        "unsorted or duplicate lazy shards"
                    );
                }
                prev_shard_last_vid = Some(last_vid);
                // Spot-check authoritative dictionary key on first entry of each shard.
                let (first_sid, _) = decode_shard_entry(data, &sh, 0)?;
                ensure!(
                    keys.label_value_id(first_sid, nid) == Some(first_vid),
                    "shard posting does not match dictionary label"
                );
                shard_refs.push(sh);
                base_slot += s.value_count;
            }

            if lh.total_values <= LAZY_LABEL_THRESHOLD {
                eager_jobs.push((nid, shard_refs, bmp, trigram_mmap));
            } else {
                lazy_shards_to_validate.extend_from_slice(&shard_refs);
                // High-cardinality labels remain lazily mmap-backed (0 ms startup decode!).
                let lazy = LazyMmapLabel {
                    backing: backing.clone(),
                    total_values: lh.total_values,
                    shards: shard_refs,
                    trigram_mmap,
                };
                postings[nid as usize] = LabelIndex::from_lazy_mmap(lazy, bmp);
            }
        }

        // Validate every lazy shard's `val_id` bounds, strict ascending lex order, inline
        // singleton `< through`, and non-singleton blob entries in parallel (pages are already
        // hot in cache from `IndexImage::open`'s CRC32 pass, so this takes < 1-2ms and guarantees
        // no valid-CRC malformed shard can ever OOB-panic on lazy query or hydration).
        let validate_lazy_shard = |sh: &LazyShardRef| -> Result<()> {
            let mut prev_bytes: Option<&[u8]> = None;
            for local in 0..sh.value_count {
                let vid = sh.val_id(data, local);
                ensure!(
                    (vid as usize) < values.len(),
                    "shard value id out of bounds"
                );
                let cur_bytes = values.get_bytes(vid);
                if let Some(prev) = prev_bytes {
                    ensure!(prev < cur_bytes, "unsorted or duplicate lazy shard value");
                }
                prev_bytes = Some(cur_bytes);
                let meta = sh.posting_meta(data, local);
                if (meta & NON_SINGLETON_FLAG) == 0 {
                    ensure!((meta as usize) < sh.through, "invalid singleton posting");
                } else {
                    let _ = decode_shard_entry(data, sh, local)?;
                }
            }
            Ok(())
        };
        if lazy_shards_to_validate.len() >= 2 {
            lazy_shards_to_validate
                .par_iter()
                .try_for_each(validate_lazy_shard)?;
        } else {
            for sh in &lazy_shards_to_validate {
                validate_lazy_shard(sh)?;
            }
        }

        // Hydrate low-cardinality labels (<= 4096 values, e.g. __name__, service, region)
        // so hot exact lookups get O(1) zero-copy `Cow::Borrowed(&Postings::Large)`.
        let hydrate_low_card = |(nid, shard_refs, bmp, trigram_mmap): (
            NameId,
            Vec<LazyShardRef>,
            RoaringBitmap,
            Option<MmapTrigram>,
        )|
         -> Result<(NameId, LabelIndex)> {
            let total: usize = shard_refs.iter().map(|s| s.value_count).sum();
            let mut entries = Vec::with_capacity(total);
            let mut prev_bytes: Option<&[u8]> = None;
            for sh in &shard_refs {
                for local in 0..sh.value_count {
                    let vid = sh.val_id(data, local);
                    ensure!((vid as usize) < values.len(), "value id out of bounds");
                    let cur_bytes = values.get_bytes(vid);
                    if let Some(prev) = prev_bytes {
                        ensure!(prev < cur_bytes, "unsorted or duplicate shard value");
                    }
                    prev_bytes = Some(cur_bytes);
                    let (first, many) = decode_shard_entry(data, sh, local)?;
                    ensure!(
                        keys.label_value_id(first, nid) == Some(vid),
                        "posting does not match dictionary label"
                    );
                    entries.push(LabelValueEntry {
                        val_id: vid,
                        first,
                        many: many.map(Box::new),
                    });
                }
            }
            let mut by_val = HashTable::with_capacity(entries.len());
            for (slot, e) in entries.iter().enumerate() {
                let h = hash_u32(e.val_id);
                if by_val
                    .find(h, |&existing| entries[existing as usize].val_id == e.val_id)
                    .is_some()
                {
                    bail!("duplicate label value");
                }
                by_val.insert_unique(h, slot as u32, |&s| hash_u32(entries[s as usize].val_id));
            }
            Ok((
                nid,
                LabelIndex::from_restored_sorted(entries, by_val, bmp, trigram_mmap),
            ))
        };

        let hydrated: Vec<(NameId, LabelIndex)> = if eager_jobs.len() >= 2 && dir.through >= 1_024 {
            eager_jobs
                .into_par_iter()
                .map(hydrate_low_card)
                .collect::<Result<Vec<_>>>()?
        } else {
            eager_jobs
                .into_iter()
                .map(hydrate_low_card)
                .collect::<Result<Vec<_>>>()?
        };
        for (nid, li) in hydrated {
            postings[nid as usize] = li;
        }

        let metric_nid = names
            .get(crate::model::NAME)
            .context("missing metric names")?;
        ensure!(
            postings[metric_nid as usize].total_posting_count() == dir.through,
            "incomplete inverted index"
        );

        Ok(postings)
    }

    pub(super) fn decode_prefix(
        self,
        keys: &Keys,
        names: &StringPool,
        values: &StringPool,
        prefix_crc: u32,
    ) -> Result<Vec<LabelIndex>> {
        let through = self.through;
        let backing = self.into_backing();
        Self::build_postings_from_backing(backing, keys, names, values, prefix_crc, through)
    }

    /// Speculatively reconstruct the entire `Catalog` (`names`, `values`, `keys`, `ids` shards,
    /// `name_postings`, lazy `mmap` posting shards, `MmapTrigram`, and exact `key_crc`) from
    /// the embedded `CatalogSnapshot` inside `ZMPS0003` — bypassing sequential `series.log`
    /// re-parsing during cold restart.
    ///
    /// Returns `(catalog, saved_prefix_crc)`. Caller MUST authenticate `saved_prefix_crc`
    /// against the authoritative `series.log` prefix `0..catalog.len()` before trusting it.
    pub fn decode_catalog_speculative(self) -> Result<(Catalog, u32)> {
        ensure!(self.has_catalog, "index image has no catalog snapshot");
        let through = self.through;
        let saved_prefix_crc = self.prefix_crc;
        let backing = self.into_backing();
        let data = backing.as_slice();
        let dir = parse_directory(data)?;
        ensure!(
            dir.through == through && dir.catalog_len > 0,
            "missing catalog snapshot"
        );

        let mut cat_input = &data[dir.catalog_offset..dir.catalog_offset + dir.catalog_len];
        let name_lens_len = read_u32(&mut cat_input)? as usize;
        let name_raw_len = read_u32(&mut cat_input)? as usize;
        let name_lens = read_slice(&mut cat_input, name_lens_len)?;
        let name_raw = read_slice(&mut cat_input, name_raw_len)?;

        // Decompress values + keys LZ4 chunks and build names/values/keys in parallel.
        let val_lens = decompress_chunked_lz4(&mut cat_input)?;
        let val_raw = decompress_chunked_lz4(&mut cat_input)?;
        let key_lens = decompress_chunked_lz4(&mut cat_input)?;
        let key_raw = decompress_chunked_lz4(&mut cat_input)?;
        ensure!(cat_input.is_empty(), "trailing bytes in catalog snapshot");

        let (pools_res, keys_res) = rayon::join(
            || -> Result<(StringPool, StringPool)> {
                let names = StringPool::from_snapshot_bytes(name_lens, name_raw)?;
                let values = StringPool::from_snapshot_bytes(&val_lens, &val_raw)?;
                Ok((names, values))
            },
            || Keys::from_snapshot_bytes(&key_lens, &key_raw),
        );
        let (names, values) = pools_res?;
        let keys = keys_res?;
        ensure!(keys.len() == through, "snapshot keys length mismatch");

        // Reconstruct sorted `name_order` and special label NameIds.
        let mut name_order: Vec<NameId> = (0..names.len() as NameId).collect();
        name_order.sort_unstable_by(|&a, &b| names.get_bytes(a).cmp(names.get_bytes(b)));
        let metric_name_id = names.get(crate::model::NAME);
        let type_name_id = names.get("__type__");
        let unit_name_id = names.get("__unit__");

        // Overlap parallel `ids` shard population (with bounds validation) and lazy postings setup.
        let (ids_res, postings_res) = rayon::join(
            || -> Result<Box<[HashTable<SeriesId>; ID_SHARDS]>> {
                // Phase 1: Validate every key's `(nid, vid)` bounds & compute fingerprints in parallel.
                let chunk_size = (through / (rayon::current_num_threads().max(1) * 2)).max(2_048);
                let num_chunks = through.div_ceil(chunk_size);
                let chunk_shards: Vec<Vec<Vec<(u64, SeriesId)>>> = (0..num_chunks)
                    .into_par_iter()
                    .map(|c| -> Result<Vec<Vec<(u64, SeriesId)>>> {
                        let lo = c * chunk_size;
                        let hi = (lo + chunk_size).min(through);
                        let mut local: Vec<Vec<(u64, SeriesId)>> =
                            (0..ID_SHARDS).map(|_| Vec::new()).collect();
                        let mut buf = super::KeyBytes::new();
                        for i in lo..hi {
                            let id = i as SeriesId;
                            let h = keys.validate_and_fingerprint(id, &names, &values, &mut buf)?;
                            local[id_shard_index(h)].push((h, id));
                        }
                        Ok(local)
                    })
                    .collect::<Result<Vec<_>>>()?;

                // Phase 2: Populate all 64 hash shards in parallel.
                let tables: Vec<HashTable<SeriesId>> = (0..ID_SHARDS)
                    .into_par_iter()
                    .map(|shard| -> Result<HashTable<SeriesId>> {
                        let total: usize = chunk_shards.iter().map(|cs| cs[shard].len()).sum();
                        let mut table = HashTable::with_capacity(total);
                        for cs in &chunk_shards {
                            for &(hash, id) in &cs[shard] {
                                match table.entry(
                                    hash,
                                    |&existing| keys.equals_id(existing, id),
                                    |&existing| keys.fingerprint(existing, &names, &values),
                                ) {
                                    Entry::Occupied(_) => {
                                        bail!("duplicate series definition in snapshot")
                                    }
                                    Entry::Vacant(slot) => {
                                        slot.insert(id);
                                    }
                                }
                            }
                        }
                        Ok(table)
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(tables
                    .into_boxed_slice()
                    .try_into()
                    .unwrap_or_else(|_| unreachable!("exact shard count")))
            },
            || {
                Self::build_postings_from_backing(
                    backing.clone(),
                    &keys,
                    &names,
                    &values,
                    saved_prefix_crc,
                    through,
                )
            },
        );
        let ids = ids_res?;
        let postings = postings_res?;

        let catalog = Catalog::from_restored_snapshot(
            names,
            values,
            name_order,
            keys,
            ids,
            postings,
            metric_name_id,
            type_name_id,
            unit_name_id,
            saved_prefix_crc,
            through,
        );
        Ok((catalog, saved_prefix_crc))
    }

    /// Reconstruct a verified `Catalog` from this `ZMPS0003` image after verifying
    /// `expected_prefix_crc` matches the authoritative `series.log` prefix.
    pub fn restore_catalog(self, expected_prefix_crc: u32) -> Result<Catalog> {
        ensure!(
            self.prefix_crc == expected_prefix_crc,
            "dictionary prefix differs"
        );
        let (cat, _) = self.decode_catalog_speculative()?;
        Ok(cat)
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
        if self.postings.len() < num_names {
            self.postings.resize_with(num_names, LabelIndex::default);
        }
        if delta < 4_096 || num_names == 0 {
            for i in start..end {
                self.index_existing_key(i as SeriesId);
            }
            return;
        }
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

        let active_nids: Vec<NameId> = self
            .name_order
            .iter()
            .copied()
            .filter(|&nid| !self.postings[nid as usize].is_empty())
            .collect();
        if active_nids.is_empty() {
            return Ok(None);
        }

        // Overlap LZ4 CatalogSnapshot serialization with posting shards + trigram serialization.
        let (catalog_res, index_res) = rayon::join(
            || serialize_catalog_snapshot(self, through),
            || self.serialize_postings_and_trigrams(&active_nids, through),
        );
        let (catalog_blob, catalog_crc32) = match catalog_res {
            Ok(blob) => {
                let crc = crc32fast::hash(&blob);
                (blob, crc)
            }
            Err(e) => {
                tracing::warn!(%e, "skipping catalog snapshot in postings.idx");
                (Vec::new(), 0)
            }
        };
        let (label_plans, shard_specs, encoded_shards, trigram_blobs) = index_res?;

        // Compute exact layout sizes and offsets.
        let mut label_table_len = 0usize;
        for lp in &label_plans {
            let name = self.names.get_bytes(lp.nid);
            // u16 len + name + total(4) + first_shard(4) + num_shards(4) + tri_off(8) + tri_len(4) + tri_crc(4) + bmp_len(4) + bmp
            label_table_len += 2 + name.len() + 32 + lp.name_bmp_bytes.len();
        }
        let shard_dir_len = shard_specs.len() * SHARD_DIR_ENTRY_LEN;
        let payload_start = HEADER_LEN + label_table_len + shard_dir_len + 4 + 4; // catalog_crc32 + dir_crc32
        let total_shards_len: usize = encoded_shards.iter().map(|(b, _)| b.len()).sum();
        let total_trigrams_len: usize = trigram_blobs
            .iter()
            .map(|t| t.as_ref().map_or(0, |(b, _)| b.len()))
            .sum();
        let trigram_start = payload_start + total_shards_len;
        let has_catalog = !catalog_blob.is_empty();
        let catalog_offset = if has_catalog {
            trigram_start + total_trigrams_len
        } else {
            0
        };
        let total_size = trigram_start + total_trigrams_len + catalog_blob.len();

        let prefix_crc = self.key_crc.clone().finalize();
        let mut bytes = Vec::with_capacity(total_size);
        // Header (36 bytes + 4-byte header CRC32 = 40 bytes).
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(through as u32).to_le_bytes());
        bytes.extend_from_slice(&prefix_crc.to_le_bytes());
        bytes.extend_from_slice(&(label_plans.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(shard_specs.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&(catalog_offset as u64).to_le_bytes());
        bytes.extend_from_slice(&(catalog_blob.len() as u32).to_le_bytes());
        let header_crc = crc32fast::hash(&bytes[..36]);
        bytes.extend_from_slice(&header_crc.to_le_bytes());

        // Label table.
        let mut tri_cursor = trigram_start;
        for (lp, tri) in label_plans.iter().zip(&trigram_blobs) {
            let name = self.names.get_bytes(lp.nid);
            bytes.extend_from_slice(&(name.len() as u16).to_le_bytes());
            bytes.extend_from_slice(name);
            bytes.extend_from_slice(&(lp.total_values as u32).to_le_bytes());
            bytes.extend_from_slice(&(lp.first_shard as u32).to_le_bytes());
            bytes.extend_from_slice(&(lp.num_shards as u32).to_le_bytes());
            if let Some((tb, tcrc)) = tri {
                bytes.extend_from_slice(&(tri_cursor as u64).to_le_bytes());
                bytes.extend_from_slice(&(tb.len() as u32).to_le_bytes());
                bytes.extend_from_slice(&tcrc.to_le_bytes());
                tri_cursor += tb.len();
            } else {
                bytes.extend_from_slice(&0u64.to_le_bytes());
                bytes.extend_from_slice(&0u32.to_le_bytes());
                bytes.extend_from_slice(&0u32.to_le_bytes());
            }
            bytes.extend_from_slice(&(lp.name_bmp_bytes.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&lp.name_bmp_bytes);
        }

        // Shard directory.
        let mut shard_cursor = payload_start;
        for (spec, (payload, crc)) in shard_specs.iter().zip(&encoded_shards) {
            bytes.extend_from_slice(&(spec.label_idx as u32).to_le_bytes());
            bytes.extend_from_slice(&(spec.value_count as u32).to_le_bytes());
            bytes.extend_from_slice(&(shard_cursor as u64).to_le_bytes());
            bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            bytes.extend_from_slice(&crc.to_le_bytes());
            shard_cursor += payload.len();
        }
        bytes.extend_from_slice(&catalog_crc32.to_le_bytes());
        let dir_crc = crc32fast::hash(&bytes[HEADER_LEN..]);
        bytes.extend_from_slice(&dir_crc.to_le_bytes());
        debug_assert_eq!(bytes.len(), payload_start);

        // Shard payloads.
        for (payload, _) in encoded_shards {
            bytes.extend_from_slice(&payload);
        }
        debug_assert_eq!(bytes.len(), trigram_start);

        // Trigram sections.
        for (tb, _) in trigram_blobs.into_iter().flatten() {
            bytes.extend_from_slice(&tb);
        }
        if has_catalog {
            debug_assert_eq!(bytes.len(), catalog_offset);
            // Catalog snapshot.
            bytes.extend_from_slice(&catalog_blob);
        }
        debug_assert_eq!(bytes.len(), total_size);

        Ok(Some(IndexImage {
            through,
            bytes,
            backing: None,
            prefix_crc,
            has_catalog,
        }))
    }

    #[allow(clippy::type_complexity)]
    fn serialize_postings_and_trigrams(
        &self,
        active_nids: &[NameId],
        through: usize,
    ) -> Result<(
        Vec<LabelSerializePlan>,
        Vec<ShardSerializeSpec>,
        Vec<(Vec<u8>, u32)>,
        Vec<Option<(Vec<u8>, u32)>>,
    )> {
        let build_label_plan = |&nid: &NameId| -> Result<LabelSerializePlan> {
            let li = &self.postings[nid as usize];
            let mut bmp = li.name_postings().clone();
            // Run-compress on disk for minimal footprint; decompressed via
            // `remove_run_compression()` on load so Q92 stays word-level fast.
            bmp.optimize();
            let mut name_bmp_bytes = Vec::with_capacity(bmp.serialized_size());
            bmp.serialize_into(&mut name_bmp_bytes)?;
            if let Some(lazy) = li.as_lazy() {
                return Ok(LabelSerializePlan {
                    nid,
                    total_values: lazy.total_values,
                    sorted_slots: Vec::new(),
                    name_bmp_bytes,
                    first_shard: 0,
                    num_shards: lazy.shards.len(),
                    is_lazy: true,
                });
            }
            let sorted_slots = li.sorted_slots_snapshot(&self.values);
            let num_shards = sorted_slots.len().div_ceil(SHARD_VALUES);
            Ok(LabelSerializePlan {
                nid,
                total_values: sorted_slots.len(),
                sorted_slots,
                name_bmp_bytes,
                first_shard: 0,
                num_shards,
                is_lazy: false,
            })
        };

        let mut label_plans: Vec<LabelSerializePlan> = if active_nids.len() >= 2 && through >= 1_024
        {
            active_nids
                .par_iter()
                .map(build_label_plan)
                .collect::<Result<Vec<_>>>()?
        } else {
            active_nids
                .iter()
                .map(build_label_plan)
                .collect::<Result<Vec<_>>>()?
        };

        let mut shard_specs: Vec<ShardSerializeSpec> = Vec::new();
        for (label_idx, lp) in label_plans.iter_mut().enumerate() {
            lp.first_shard = shard_specs.len();
            if lp.is_lazy {
                let lazy = self.postings[lp.nid as usize].as_lazy().unwrap();
                for (si, sh) in lazy.shards.iter().enumerate() {
                    shard_specs.push(ShardSerializeSpec {
                        label_idx,
                        nid: lp.nid,
                        start: si,
                        end: si + 1,
                        value_count: sh.value_count,
                        is_lazy: true,
                    });
                }
            } else {
                let total = lp.sorted_slots.len();
                let mut off = 0usize;
                while off < total {
                    let end = (off + SHARD_VALUES).min(total);
                    shard_specs.push(ShardSerializeSpec {
                        label_idx,
                        nid: lp.nid,
                        start: off,
                        end,
                        value_count: end - off,
                        is_lazy: false,
                    });
                    off = end;
                }
            }
        }

        // Encode shard payloads (inline singleton layout) in parallel.
        let encode_shard = |spec: &ShardSerializeSpec| -> Result<(Vec<u8>, u32)> {
            let li = &self.postings[spec.nid as usize];
            if spec.is_lazy {
                let lazy = li.as_lazy().unwrap();
                let sh = &lazy.shards[spec.start];
                let slice = &lazy.backing.as_slice()[sh.offset..sh.offset + sh.len];
                let crc = crc32fast::hash(slice);
                return Ok((slice.to_vec(), crc));
            }
            let entries = li.mem_entries().unwrap();
            let slots = &label_plans[spec.label_idx].sorted_slots[spec.start..spec.end];
            let c = slots.len();
            let mut val_ids = Vec::with_capacity(c * 4);
            let mut metas = Vec::with_capacity(c * 4);
            let mut blob = Vec::new();
            for &slot in slots {
                let e = &entries[slot as usize];
                val_ids.extend_from_slice(&e.val_id.to_le_bytes());
                match e.many.as_deref() {
                    None => {
                        debug_assert!((e.first & NON_SINGLETON_FLAG) == 0);
                        metas.extend_from_slice(&e.first.to_le_bytes());
                    }
                    Some(Postings::One(id)) => {
                        debug_assert!((*id & NON_SINGLETON_FLAG) == 0);
                        metas.extend_from_slice(&id.to_le_bytes());
                    }
                    Some(Postings::Small(ids)) => {
                        let off = u32::try_from(blob.len())
                            .ok()
                            .filter(|&o| (o & NON_SINGLETON_FLAG) == 0)
                            .context("shard blob exceeds 2 GiB")?;
                        metas.extend_from_slice(&(NON_SINGLETON_FLAG | off).to_le_bytes());
                        blob.extend_from_slice(&(ids.len() as u32).to_le_bytes());
                        for &id in ids {
                            blob.extend_from_slice(&id.to_le_bytes());
                        }
                    }
                    Some(Postings::Large(bitmap)) => {
                        let off = u32::try_from(blob.len())
                            .ok()
                            .filter(|&o| (o & NON_SINGLETON_FLAG) == 0)
                            .context("shard blob exceeds 2 GiB")?;
                        metas.extend_from_slice(&(NON_SINGLETON_FLAG | off).to_le_bytes());
                        blob.extend_from_slice(&(bitmap.len() as u32).to_le_bytes());
                        bitmap.serialize_into(&mut blob)?;
                    }
                }
            }
            let mut out = Vec::with_capacity(4 + val_ids.len() + metas.len() + blob.len());
            out.extend_from_slice(&(c as u32).to_le_bytes());
            out.extend_from_slice(&val_ids);
            out.extend_from_slice(&metas);
            out.extend_from_slice(&blob);
            let crc = crc32fast::hash(&out);
            Ok((out, crc))
        };

        // Serialize trigram sections for all high-card labels (`V > TRIGRAM_THRESHOLD`).
        let encode_trigram = |lp: &LabelSerializePlan| -> Result<Option<(Vec<u8>, u32)>> {
            if lp.total_values <= TRIGRAM_THRESHOLD {
                return Ok(None);
            }
            let li = &self.postings[lp.nid as usize];
            if let Some(lazy) = li.as_lazy() {
                if let Some(mm) = &lazy.trigram_mmap {
                    let raw = mm.raw_section();
                    let crc = crc32fast::hash(raw);
                    return Ok(Some((raw.to_vec(), crc)));
                }
                let data = lazy.backing.as_slice();
                let mut sorted_vids = Vec::with_capacity(lazy.total_values);
                for sh in &lazy.shards {
                    for local in 0..sh.value_count {
                        sorted_vids.push(sh.val_id(data, local));
                    }
                }
                let sec = MmapTrigram::serialize_for_sorted_vids(&sorted_vids, &self.values)?;
                let crc = crc32fast::hash(&sec);
                return Ok(Some((sec, crc)));
            }
            let entries = li.mem_entries().unwrap();
            let sorted_vids: Vec<ValueId> = lp
                .sorted_slots
                .iter()
                .map(|&s| entries[s as usize].val_id)
                .collect();
            let sec = MmapTrigram::serialize_for_sorted_vids(&sorted_vids, &self.values)?;
            let crc = crc32fast::hash(&sec);
            Ok(Some((sec, crc)))
        };

        let (shards_res, trigrams_res) = rayon::join(
            || -> Result<Vec<(Vec<u8>, u32)>> {
                if shard_specs.len() >= 2 && through >= 1_024 {
                    shard_specs
                        .par_iter()
                        .map(encode_shard)
                        .collect::<Result<Vec<_>>>()
                } else {
                    shard_specs
                        .iter()
                        .map(encode_shard)
                        .collect::<Result<Vec<_>>>()
                }
            },
            || -> Result<Vec<Option<(Vec<u8>, u32)>>> {
                label_plans
                    .iter()
                    .map(encode_trigram)
                    .collect::<Result<Vec<_>>>()
            },
        );
        Ok((label_plans, shard_specs, shards_res?, trigrams_res?))
    }
}

struct LabelSerializePlan {
    nid: NameId,
    total_values: usize,
    sorted_slots: Vec<u32>,
    name_bmp_bytes: Vec<u8>,
    first_shard: usize,
    num_shards: usize,
    is_lazy: bool,
}

struct ShardSerializeSpec {
    label_idx: usize,
    nid: NameId,
    start: usize,
    end: usize,
    value_count: usize,
    is_lazy: bool,
}
