use super::journal::{Journal, RawFrame, SERIES, le_u32, sync_dir};
use crate::{
    catalog::{Catalog, ID_SHARDS, IndexImage, id_shard_index},
    model::{self, Metadata, SeriesId, fingerprint},
};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use rayon::prelude::*;
use std::{cell::RefCell, io::Write, path::Path};

const INDEX: &str = "postings.idx";

// An empty key followed by a length above MAX_FRAME is reserved for a
// compressed dictionary block. The outer frame authenticates its scope.
const PACKED_LZ4: &[u8; 6] = b"\0\0\xff\xff\xff\xff";
const PACKED_ZSTD: &[u8; 6] = b"\0\0\xff\xff\xff\xfe";
const MAX_PACKED_INPUT: usize = 4 << 20;
const COMPACT_SLAB_BYTES: usize = 4 << 20;
const COMPACT_LOCK_CHUNK: usize = 8192;
const COMPACT_ZSTD_LEVEL: i32 = 3;

thread_local! {
    static DICT_CCTX: RefCell<Option<zstd::bulk::Compressor<'static>>> =
        const { RefCell::new(None) };
    static DICT_DCTX: RefCell<Option<zstd::bulk::Decompressor<'static>>> =
        const { RefCell::new(None) };
}

fn zstd_compress_frame(raw: &[u8], level: i32) -> Result<Vec<u8>> {
    let bound = zstd::zstd_safe::compress_bound(raw.len());
    let mut buf = Vec::with_capacity(10 + bound);
    buf.extend_from_slice(PACKED_ZSTD);
    buf.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    buf.resize(10 + bound, 0);
    let n = if level == 1 {
        DICT_CCTX.with(|cell| {
            let mut slot = cell.borrow_mut();
            let cctx = match slot.as_mut() {
                Some(c) => c,
                None => slot
                    .insert(zstd::bulk::Compressor::new(1).context("zstd dict compressor init")?),
            };
            cctx.compress_to_buffer(raw, &mut buf[10..])
                .context("zstd dictionary compression failed")
        })?
    } else {
        zstd::bulk::compress_to_buffer(raw, &mut buf[10..], level)
            .context("zstd dictionary compression failed")?
    };
    buf.truncate(10 + n);
    Ok(buf)
}

/// Encodes a single `<= MAX_PACKED_INPUT` dictionary payload into its on-disk journal frame
/// (Zstd-1 compressed when `indexed` and smaller than `raw`). Returns `Ok(None)` when `indexed`
/// and `raw.len() > MAX_PACKED_INPUT` so callers split across multiple frames.
pub(super) fn encode_single_frame<'a>(
    raw: &'a [u8],
    indexed: bool,
) -> Result<Option<std::borrow::Cow<'a, [u8]>>> {
    if indexed && raw.len() > MAX_PACKED_INPUT {
        return Ok(None);
    }
    if indexed && (256..=MAX_PACKED_INPUT).contains(&raw.len()) {
        let packed = zstd_compress_frame(raw, 1)?;
        if packed.len() < raw.len() {
            return Ok(Some(std::borrow::Cow::Owned(packed)));
        }
    }
    Ok(Some(std::borrow::Cow::Borrowed(raw)))
}

fn append_chunk(log: &mut Journal, raw: &[u8], indexed: bool) -> Result<()> {
    if let Some(frame) = encode_single_frame(raw, indexed)? {
        return log.append(&frame);
    }
    log.append(raw)
}

/// Append dictionary records, splitting payloads > `MAX_PACKED_INPUT` along record
/// boundaries so large batches stay Zstd-compressed instead of falling back to raw bytes.
pub fn append(log: &mut Journal, raw: &[u8], indexed: bool) -> Result<()> {
    if !indexed || raw.len() <= MAX_PACKED_INPUT {
        return append_chunk(log, raw, indexed);
    }
    let mut start = 0usize;
    let mut pos = 0usize;
    while pos < raw.len() {
        if raw.len() - pos < 2 {
            break;
        }
        let n = u16::from_le_bytes([raw[pos], raw[pos + 1]]) as usize;
        let rec_len = if n == 0 {
            if raw.len() - pos < 6 {
                break;
            }
            6 + le_u32(&raw[pos + 2..]) as usize
        } else {
            2 + n
        };
        if pos + rec_len > raw.len() {
            break;
        }
        if pos > start && (pos - start) + rec_len > MAX_PACKED_INPUT {
            append_chunk(log, &raw[start..pos], indexed)?;
            start = pos;
        }
        pos += rec_len;
    }
    if start < raw.len() {
        append_chunk(log, &raw[start..], indexed)?;
    }
    Ok(())
}

/// Atomically compact standalone `series.log` into 4 MiB Zstd-3 frames while preserving
/// exact `0..series` registration order, `key_crc`, domain binding, and all metadata.
/// Holds `cat_lock.read()` only for short sequential chunks and runs Zstd compression in
/// parallel outside all locks.
pub(super) fn compact(
    dir: &Path,
    cat_lock: &RwLock<Catalog>,
    series: usize,
    identity: Option<&crate::tenant::Identity>,
) -> Result<Journal> {
    let mut slabs: Vec<Vec<u8>> = Vec::new();
    let mut cur = Vec::with_capacity(COMPACT_SLAB_BYTES.min(series.saturating_mul(160).max(4096)));
    let mut key_buf = Vec::with_capacity(256);
    let mut id = 0usize;
    while id < series {
        let end = (id + COMPACT_LOCK_CHUNK).min(series);
        let cat = cat_lock.read();
        for sid in id..end {
            key_buf.clear();
            cat.key_into(sid as SeriesId, &mut key_buf);
            let rec_len = 2 + key_buf.len();
            if !cur.is_empty() && cur.len() + rec_len > COMPACT_SLAB_BYTES {
                slabs.push(std::mem::take(&mut cur));
                cur.reserve(COMPACT_SLAB_BYTES);
            }
            define(&mut cur, &key_buf);
        }
        id = end;
    }
    {
        let cat = cat_lock.read();
        for (name, meta) in &cat.metadata {
            let mut mrec = Vec::new();
            metadata(&mut mrec, name, meta)?;
            if !cur.is_empty() && cur.len() + mrec.len() > COMPACT_SLAB_BYTES {
                slabs.push(std::mem::take(&mut cur));
            }
            cur.extend_from_slice(&mrec);
        }
    }
    if !cur.is_empty() {
        slabs.push(cur);
    }

    // Compress all 4 MiB slabs in parallel with Zstd level 3 (reusing Compressor per worker).
    let frames: Vec<Vec<u8>> = if slabs.len() >= 2 {
        slabs
            .into_par_iter()
            .map_init(
                || None::<zstd::bulk::Compressor<'static>>,
                |cctx, raw| -> Result<Vec<u8>> {
                    if (256..=MAX_PACKED_INPUT).contains(&raw.len()) {
                        let comp = match cctx {
                            Some(c) => c,
                            None => cctx.insert(
                                zstd::bulk::Compressor::new(COMPACT_ZSTD_LEVEL)
                                    .context("zstd dict compressor init")?,
                            ),
                        };
                        let bound = zstd::zstd_safe::compress_bound(raw.len());
                        let mut buf = Vec::with_capacity(10 + bound);
                        buf.extend_from_slice(PACKED_ZSTD);
                        buf.extend_from_slice(&(raw.len() as u32).to_le_bytes());
                        buf.resize(10 + bound, 0);
                        let n = comp
                            .compress_to_buffer(&raw, &mut buf[10..])
                            .context("zstd dictionary compaction failed")?;
                        if 10 + n < raw.len() {
                            buf.truncate(10 + n);
                            return Ok(buf);
                        }
                    }
                    Ok(raw)
                },
            )
            .collect::<Result<Vec<_>>>()?
    } else {
        slabs
            .into_iter()
            .map(|raw| -> Result<Vec<u8>> {
                if (256..=MAX_PACKED_INPUT).contains(&raw.len()) {
                    let packed = zstd_compress_frame(&raw, COMPACT_ZSTD_LEVEL)?;
                    if packed.len() < raw.len() {
                        return Ok(packed);
                    }
                }
                Ok(raw)
            })
            .collect::<Result<Vec<_>>>()?
    };

    let tmp = dir.join(".series.log.compact.tmp");
    let dst = dir.join("series.log");
    let result = (|| -> Result<(u64, u64)> {
        let mut j = Journal::create_temp(&tmp, SERIES, identity)?;
        for frame in &frames {
            j.append(frame)?;
        }
        j.sync_all()?;
        let (len, count) = (j.length, j.frames);
        drop(j);
        std::fs::rename(&tmp, &dst)?;
        sync_dir(dir)?;
        Ok((len, count))
    })();
    match result {
        Ok((len, count)) => Journal::open_existing(&dst, SERIES, identity, len, count),
        Err(err) => {
            let _ = std::fs::remove_file(&tmp);
            Err(err)
        }
    }
}

fn unpack_owned(frame: Vec<u8>) -> Result<Vec<u8>> {
    let zstd = if frame.starts_with(PACKED_ZSTD) {
        true
    } else if frame.starts_with(PACKED_LZ4) {
        false
    } else {
        return Ok(frame);
    };
    ensure!(frame.len() > 10, "short packed dictionary frame");
    let n = le_u32(&frame[6..]) as usize;
    ensure!(
        frame.len() < n && n <= MAX_PACKED_INPUT,
        "invalid packed dictionary length"
    );
    let mut unpacked = vec![0u8; n];
    let got = if zstd {
        DICT_DCTX.with(|cell| {
            let mut slot = cell.borrow_mut();
            let dctx = match slot.as_mut() {
                Some(d) => d,
                None => slot.insert(
                    zstd::bulk::Decompressor::new().context("zstd dict decompressor init")?,
                ),
            };
            dctx.decompress_to_buffer(&frame[10..], &mut unpacked)
                .context("zstd dictionary decompression failed")
        })?
    } else {
        lz4_flex::block::decompress_into(&frame[10..], &mut unpacked)?
    };
    ensure!(got == n, "short packed dictionary payload");
    Ok(unpacked)
}

struct DecodedFrame {
    data: Vec<u8>,
    key_spans: Vec<(usize, usize)>,
    hashes: Vec<u64>,
    meta: Vec<(usize, String, Metadata)>,
    frame_crc: crc32fast::Hasher,
}

fn decode_frame(raw: RawFrame, parallel_inner: bool) -> Result<DecodedFrame> {
    let offset = raw.offset;
    ensure!(
        crc32fast::hash(&raw.data) == raw.crc,
        "journal checksum mismatch at {offset}"
    );
    let data = unpack_owned(raw.data).with_context(|| format!("invalid frame at {offset}"))?;
    let mut key_spans: Vec<(usize, usize)> = Vec::new();
    let mut meta: Vec<(usize, String, Metadata)> = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        ensure!(data.len() - pos >= 2, "truncated dictionary record");
        let n = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if n == 0 {
            ensure!(data.len() - pos >= 4, "truncated metric metadata");
            let len = le_u32(&data[pos..]) as usize;
            ensure!(len <= data.len() - pos - 4, "short metric metadata");
            let (name, m): (String, Metadata) =
                serde_json::from_slice(&data[pos + 4..pos + 4 + len])?;
            meta.push((key_spans.len(), name, m));
            pos += 4 + len;
        } else {
            ensure!(data.len() - pos >= n, "truncated series key");
            key_spans.push((pos, pos + n));
            pos += n;
        }
    }
    let hashes: Vec<u64> = if parallel_inner && key_spans.len() >= 64 {
        key_spans
            .par_iter()
            .map(|&(a, b)| {
                let key = &data[a..b];
                model::check_key(key)?;
                Ok(fingerprint(key))
            })
            .collect::<Result<Vec<u64>>>()
            .with_context(|| format!("invalid frame at {offset}"))?
    } else {
        let mut out = Vec::with_capacity(key_spans.len());
        for &(a, b) in &key_spans {
            let key = &data[a..b];
            model::check_key(key).with_context(|| format!("invalid frame at {offset}"))?;
            out.push(fingerprint(key));
        }
        out
    };
    let mut frame_crc = crc32fast::Hasher::new();
    if meta.is_empty() {
        // Pure key frame bytes are already `[u16 len][key]...` in exact registration order.
        frame_crc.update(&data);
    } else {
        for &(a, b) in &key_spans {
            frame_crc.update(&((b - a) as u16).to_le_bytes());
            frame_crc.update(&data[a..b]);
        }
    }
    Ok(DecodedFrame {
        data,
        key_spans,
        hashes,
        meta,
        frame_crc,
    })
}

struct ScannedFrame {
    data: Vec<u8>,
    key_spans: Vec<(usize, usize)>,
    meta: Vec<(String, Metadata)>,
    frame_crc: crc32fast::Hasher,
}

fn scan_frame_for_snapshot(raw: RawFrame) -> Result<ScannedFrame> {
    let offset = raw.offset;
    ensure!(
        crc32fast::hash(&raw.data) == raw.crc,
        "journal checksum mismatch at {offset}"
    );
    let data = unpack_owned(raw.data).with_context(|| format!("invalid frame at {offset}"))?;
    let mut key_spans: Vec<(usize, usize)> = Vec::new();
    let mut meta: Vec<(String, Metadata)> = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        ensure!(data.len() - pos >= 2, "truncated dictionary record");
        let n = u16::from_le_bytes([data[pos], data[pos + 1]]) as usize;
        pos += 2;
        if n == 0 {
            ensure!(data.len() - pos >= 4, "truncated metric metadata");
            let len = le_u32(&data[pos..]) as usize;
            ensure!(len <= data.len() - pos - 4, "short metric metadata");
            let (name, m): (String, Metadata) =
                serde_json::from_slice(&data[pos + 4..pos + 4 + len])?;
            meta.push((name, m));
            pos += 4 + len;
        } else {
            ensure!(data.len() - pos >= n, "truncated series key");
            key_spans.push((pos, pos + n));
            pos += n;
        }
    }
    let mut frame_crc = crc32fast::Hasher::new();
    if meta.is_empty() {
        frame_crc.update(&data);
    } else {
        for &(a, b) in &key_spans {
            frame_crc.update(&((b - a) as u16).to_le_bytes());
            frame_crc.update(&data[a..b]);
        }
    }
    Ok(ScannedFrame {
        data,
        key_spans,
        meta,
        frame_crc,
    })
}

type TailFrame = (Vec<u8>, Vec<(usize, usize)>);

struct SnapshotScan {
    log: Journal,
    total_keys: usize,
    prefix_crc: u32,
    metadata: Vec<(String, Metadata)>,
    tail_frames: Vec<TailFrame>,
}

/// Verify every `series.log` frame CRC, record boundary, and domain binding in parallel,
/// computing the exact `prefix_crc` over `0..snap_through`, extracting all metadata records,
/// and retaining ONLY trailing key spans `snap_through..total_keys` (dropping prefix data
/// immediately per 16 MiB batch).
fn scan_series_log_for_snapshot(
    path: &Path,
    identity: Option<&crate::tenant::Identity>,
    active: bool,
    snap_through: usize,
) -> Result<SnapshotScan> {
    let mut total_keys = 0usize;
    let mut prefix_crc = crc32fast::Hasher::new();
    let mut metadata: Vec<(String, Metadata)> = Vec::new();
    let mut tail_frames: Vec<TailFrame> = Vec::new();

    let log = Journal::recover_bound_batched(path, SERIES, identity, active, 16 << 20, |batch| {
        let scanned: Vec<ScannedFrame> = if batch.len() >= 2 {
            batch
                .into_par_iter()
                .map(scan_frame_for_snapshot)
                .collect::<Result<Vec<_>>>()?
        } else {
            batch
                .into_iter()
                .map(scan_frame_for_snapshot)
                .collect::<Result<Vec<_>>>()?
        };
        for mut sf in scanned {
            metadata.append(&mut sf.meta);
            let base = total_keys;
            let count = sf.key_spans.len();
            let end = base + count;
            if end <= snap_through {
                prefix_crc.combine(&sf.frame_crc);
                // Prefix bytes are verified via `prefix_crc`; drop frame buffer immediately.
            } else if base < snap_through {
                let prefix_take = snap_through - base;
                for &(a, b) in &sf.key_spans[..prefix_take] {
                    prefix_crc.update(&((b - a) as u16).to_le_bytes());
                    prefix_crc.update(&sf.data[a..b]);
                }
                let tail_spans = sf.key_spans.split_off(prefix_take);
                if !tail_spans.is_empty() {
                    tail_frames.push((sf.data, tail_spans));
                }
            } else if count > 0 {
                tail_frames.push((sf.data, sf.key_spans));
            }
            total_keys = end;
        }
        Ok(())
    })?;

    Ok(SnapshotScan {
        log,
        total_keys,
        prefix_crc: prefix_crc.finalize(),
        metadata,
        tail_frames,
    })
}

fn open_full(
    path: &Path,
    expected: usize,
    replicated: bool,
    identity: Option<&crate::tenant::Identity>,
    mut saved: Option<IndexImage>,
) -> Result<(Catalog, Journal)> {
    let mut cat = Catalog::with_capacity(expected);
    let mut ready_index: Option<(IndexImage, u32)> = None;
    let per_shard_est = expected / ID_SHARDS;
    let mut shard_entries: Vec<Vec<(u64, SeriesId)>> = (0..ID_SHARDS)
        .map(|_| Vec::with_capacity(per_shard_est))
        .collect();
    // A replica is opened from a sealed image, never from a live tail.
    let log =
        Journal::recover_bound_batched(path, SERIES, identity, !replicated, 16 << 20, |batch| {
            let decoded: Vec<DecodedFrame> = if batch.len() >= 2 {
                batch
                    .into_par_iter()
                    .map(|raw| decode_frame(raw, false))
                    .collect::<Result<Vec<_>>>()?
            } else {
                batch
                    .into_iter()
                    .map(|raw| decode_frame(raw, true))
                    .collect::<Result<Vec<_>>>()?
            };
            for mut df in decoded {
                let base = cat.len();
                let end = base + df.key_spans.len();
                let split_here = saved
                    .as_ref()
                    .is_some_and(|s| s.through > base && s.through < end);
                let mut mi = 0usize;
                for (idx, (&(a, b), hash)) in df.key_spans.iter().zip(df.hashes).enumerate() {
                    while mi < df.meta.len() && df.meta[mi].0 == idx {
                        let (_, name, meta) = std::mem::take(&mut df.meta[mi]);
                        cat.metadata.insert(name, meta);
                        mi += 1;
                    }
                    let key = &df.data[a..b];
                    let id = cat.append_recovered_key(key)?;
                    shard_entries[id_shard_index(hash)].push((hash, id));
                    if split_here {
                        cat.update_key_crc_for(key);
                        if saved.as_ref().is_some_and(|s| s.through == cat.len()) {
                            ready_index = Some((saved.take().unwrap(), cat.key_crc_digest()));
                        }
                    }
                }
                while mi < df.meta.len() {
                    let (_, name, meta) = std::mem::take(&mut df.meta[mi]);
                    cat.metadata.insert(name, meta);
                    mi += 1;
                }
                if !split_here {
                    cat.combine_key_crc(&df.frame_crc);
                    if saved.as_ref().is_some_and(|s| s.through == cat.len()) {
                        ready_index = Some((saved.take().unwrap(), cat.key_crc_digest()));
                    }
                }
            }
            Ok(())
        })?;
    cat.populate_recovered_ids_with_index(shard_entries, ready_index)?;
    // A previous process may have left a complete definition in the page
    // cache just before its first fdatasync. Reusing that ID in a new WAL
    // must be preceded by a successful sync, even if the retry adds no keys.
    if !replicated {
        log.sync()?;
    }
    drop(saved);
    cat.finish_recovery();
    Ok((cat, log))
}

pub fn open(
    dir: &Path,
    expected: usize,
    fresh: bool,
    replicated: bool,
    identity: Option<&crate::tenant::Identity>,
) -> Result<(Catalog, Journal)> {
    let path = dir.join("series.log");
    if fresh && !path.try_exists()? {
        return Ok((
            Catalog::with_capacity(expected),
            Journal::create(dir, "series.log", SERIES, identity, !replicated)?,
        ));
    }
    let saved = match IndexImage::open(&dir.join(INDEX)) {
        Some(image) if image.has_catalog_snapshot() && image.through > 0 => {
            let snap_through = image.through;
            let snap_crc = image.prefix_crc();
            let (cat_res, scan_res) = rayon::join(
                || image.decode_catalog_speculative(),
                || scan_series_log_for_snapshot(&path, identity, !replicated, snap_through),
            );
            // Any error in authoritative `series.log` itself must surface immediately.
            let scan = scan_res?;
            if scan.total_keys >= snap_through && scan.prefix_crc == snap_crc {
                match cat_res {
                    Ok((mut cat, decoded_crc)) if decoded_crc == snap_crc => {
                        for (name, meta) in scan.metadata {
                            cat.metadata.insert(name, meta);
                        }
                        if !scan.tail_frames.is_empty() {
                            let tail_count = scan.total_keys - snap_through;
                            let tail_hashes: Vec<Vec<u64>> = scan
                                .tail_frames
                                .par_iter()
                                .map(|(data, spans)| {
                                    spans
                                        .iter()
                                        .map(|&(a, b)| {
                                            let key = &data[a..b];
                                            model::check_key(key)?;
                                            Ok(fingerprint(key))
                                        })
                                        .collect::<Result<Vec<u64>>>()
                                })
                                .collect::<Result<Vec<_>>>()?;
                            let per_shard = tail_count / ID_SHARDS;
                            let mut shard_entries: Vec<Vec<(u64, SeriesId)>> = (0..ID_SHARDS)
                                .map(|_| Vec::with_capacity(per_shard))
                                .collect();
                            for ((data, spans), hashes) in scan.tail_frames.iter().zip(tail_hashes)
                            {
                                for (&(a, b), hash) in spans.iter().zip(hashes) {
                                    let key = &data[a..b];
                                    let id = cat.append_recovered_key(key)?;
                                    cat.update_key_crc_for(key);
                                    shard_entries[id_shard_index(hash)].push((hash, id));
                                }
                            }
                            cat.populate_recovered_ids_tail(shard_entries)?;
                            cat.finish_recovery();
                        }
                        if !replicated {
                            scan.log.sync()?;
                        }
                        return Ok((cat, scan.log));
                    }
                    Ok(_) => {
                        tracing::warn!(
                            "catalog snapshot CRC mismatch, falling back to full replay"
                        );
                    }
                    Err(error) => {
                        tracing::warn!(
                            %error,
                            "catalog snapshot decode failed, falling back to full replay"
                        );
                    }
                }
            } else {
                tracing::warn!(
                    snap_through,
                    total_keys = scan.total_keys,
                    "catalog snapshot prefix mismatch with series.log, falling back to full replay"
                );
            }
            drop(scan);
            None
        }
        other => other,
    };
    open_full(&path, expected, replicated, identity, saved)
}

/// Optional derived data has no part in the commit protocol. A failed write
/// leaves the dictionary authoritative and never prevents WAL reclamation.
pub(super) fn checkpoint_index(core: &super::Core) -> Result<()> {
    let image = core.catalog.read().index_image()?;
    if let Some(image) = image {
        super::journal::atomic_file(&core.config.data_dir, INDEX, |f| {
            f.write_all(&image.bytes)?;
            Ok(())
        })?;
        tracing::info!(
            series = image.through,
            bytes = image.bytes.len(),
            "saved inverted index"
        );
    }
    Ok(())
}

pub fn define(out: &mut Vec<u8>, key: &[u8]) {
    out.extend_from_slice(&(key.len() as u16).to_le_bytes());
    out.extend_from_slice(key);
}

pub fn metadata(out: &mut Vec<u8>, name: &str, metadata: &Metadata) -> Result<()> {
    let data = serde_json::to_vec(&(name, metadata))?;
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&(data.len() as u32).to_le_bytes());
    out.extend_from_slice(&data);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_dictionary_recovers_exact_ids_and_rejects_a_torn_sealed_frame() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (_, mut log) = open(dir.path(), 0, true, true, None)?;
        let mut keys = vec![];
        let mut rows = vec![];
        for id in 0..514 {
            let mut key = vec![];
            model::encode_key(
                &mut [("__name__", "connections"), ("host", &id.to_string())],
                &mut key,
            )?;
            define(&mut rows, &key);
            keys.push(key);
            if id == 0 {
                append(&mut log, &rows, false)?;
                rows.clear();
            } else if id == 512 {
                let before = log.length;
                append(&mut log, &rows, true)?;
                assert!(log.length - before < rows.len() as u64);
                rows.clear();
            }
        }
        let meta = Metadata {
            help: "Connections by host".into(),
            ..Metadata::default()
        };
        metadata(&mut rows, "connections", &meta)?;
        append(&mut log, &rows, true)?;
        log.sync()?;
        drop(log);
        let (cat, log) = open(dir.path(), 0, false, true, None)?;
        assert_eq!(cat.len(), keys.len());
        assert_eq!(cat.metadata["connections"], meta);
        for (i, key) in keys.iter().enumerate() {
            assert_eq!(cat.key(i as u32).as_slice(), key.as_slice());
        }
        let short = log.length - 1;
        log.sync_handle()?.set_len(short)?;
        drop(log);
        assert!(open(dir.path(), 0, false, true, None).is_err());
        assert_eq!(dir.path().join("series.log").metadata()?.len(), short);
        Ok(())
    }
}
