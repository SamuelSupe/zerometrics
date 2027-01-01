use super::journal::{Journal, RawFrame, SERIES, le_u32, sync_dir};
use crate::{
    catalog::{Catalog, ID_SHARDS, IndexImage, id_shard_index},
    model::{self, Metadata, SeriesId, fingerprint},
};
use anyhow::{Context, Result, ensure};
use parking_lot::RwLock;
use rayon::prelude::*;
use std::{borrow::Cow, cell::RefCell, io::Write, path::Path};

const INDEX: &str = "postings.idx";
const PACKED_LZ4: &[u8; 6] = b"\0\0\xff\xff\xff\xff";
const PACKED_ZSTD: &[u8; 6] = b"\0\0\xff\xff\xff\xfe";
const MAX_PACKED_INPUT: usize = 4 << 20;
const COMPACT_SLAB_BYTES: usize = 4 << 20;
const COMPACT_LOCK_CHUNK: usize = 8192;
const COMPACT_ZSTD_LEVEL: i32 = 3;

thread_local! {
    static DICT_CCTX: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { RefCell::new(None) };
    static DICT_DCTX: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

fn maybe_compress(raw: &[u8], level: i32) -> Result<Option<Vec<u8>>> {
    if !(256..=MAX_PACKED_INPUT).contains(&raw.len()) {
        return Ok(None);
    }
    let bound = zstd::zstd_safe::compress_bound(raw.len());
    let mut buf = Vec::with_capacity(10 + bound);
    buf.extend_from_slice(PACKED_ZSTD);
    buf.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    buf.resize(10 + bound, 0);
    let n = DICT_CCTX.with(|cell| -> Result<usize> {
        let mut slot = cell.borrow_mut();
        if !matches!(slot.as_ref(), Some((l, _)) if *l == level) {
            *slot = Some((
                level,
                zstd::bulk::Compressor::new(level).context("zstd dict compressor init")?,
            ));
        }
        slot.as_mut()
            .unwrap()
            .1
            .compress_to_buffer(raw, &mut buf[10..])
            .context("zstd dictionary compression failed")
    })?;
    buf.truncate(10 + n);
    Ok((buf.len() < raw.len()).then_some(buf))
}

pub(super) fn encode_single_frame<'a>(
    raw: &'a [u8],
    indexed: bool,
) -> Result<Option<Cow<'a, [u8]>>> {
    if indexed && raw.len() > MAX_PACKED_INPUT {
        return Ok(None);
    }
    if indexed && let Some(packed) = maybe_compress(raw, 1)? {
        return Ok(Some(Cow::Owned(packed)));
    }
    Ok(Some(Cow::Borrowed(raw)))
}

fn append_chunk(log: &mut Journal, raw: &[u8], indexed: bool) -> Result<()> {
    match encode_single_frame(raw, indexed)? {
        Some(f) => log.append(&f),
        None => log.append(raw),
    }
}

pub fn append(log: &mut Journal, raw: &[u8], indexed: bool) -> Result<()> {
    if !indexed || raw.len() <= MAX_PACKED_INPUT {
        return append_chunk(log, raw, indexed);
    }
    let (mut start, mut pos) = (0usize, 0usize);
    while raw.len() - pos >= 2 {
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

pub(super) fn compact(
    dir: &Path,
    cat_lock: &RwLock<Catalog>,
    series: usize,
    identity: Option<&crate::tenant::Identity>,
) -> Result<Journal> {
    let mut slabs = Vec::new();
    let mut cur = Vec::with_capacity(COMPACT_SLAB_BYTES.min(series.saturating_mul(160).max(4096)));
    let mut key_buf = Vec::with_capacity(256);
    for id in (0..series).step_by(COMPACT_LOCK_CHUNK) {
        let cat = cat_lock.read();
        for sid in id..(id + COMPACT_LOCK_CHUNK).min(series) {
            key_buf.clear();
            cat.key_into(sid as SeriesId, &mut key_buf);
            if !cur.is_empty() && cur.len() + 2 + key_buf.len() > COMPACT_SLAB_BYTES {
                slabs.push(std::mem::take(&mut cur));
                cur.reserve(COMPACT_SLAB_BYTES);
            }
            define(&mut cur, &key_buf);
        }
    }
    {
        let cat = cat_lock.read();
        let mut mrec = Vec::new();
        for (name, meta) in &cat.metadata {
            mrec.clear();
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
    let comp = |raw: Vec<u8>| -> Result<Vec<u8>> {
        Ok(maybe_compress(&raw, COMPACT_ZSTD_LEVEL)?.unwrap_or(raw))
    };
    let frames: Vec<Vec<u8>> = if slabs.len() >= 2 {
        slabs.into_par_iter().map(comp).collect::<Result<_>>()?
    } else {
        slabs.into_iter().map(comp).collect::<Result<_>>()?
    };
    let (tmp, dst) = (dir.join(".series.log.compact.tmp"), dir.join("series.log"));
    let written = (|| -> Result<(u64, u64)> {
        let mut j = Journal::create_temp(&tmp, SERIES, identity)?;
        for f in &frames {
            j.append(f)?;
        }
        j.sync_all()?;
        let out = (j.length, j.frames);
        drop(j);
        std::fs::rename(&tmp, &dst)?;
        sync_dir(dir)?;
        Ok(out)
    })();
    match written {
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
        DICT_DCTX.with(|cell| -> Result<usize> {
            let mut slot = cell.borrow_mut();
            let d = match slot.as_mut() {
                Some(d) => d,
                None => slot.insert(
                    zstd::bulk::Decompressor::new().context("zstd dict decompressor init")?,
                ),
            };
            d.decompress_to_buffer(&frame[10..], &mut unpacked)
                .context("zstd dictionary decompression failed")
        })?
    } else {
        lz4_flex::block::decompress_into(&frame[10..], &mut unpacked)?
    };
    ensure!(got == n, "short packed dictionary payload");
    Ok(unpacked)
}

struct ParsedFrame {
    data: Vec<u8>,
    key_spans: Vec<(usize, usize)>,
    hashes: Vec<u64>,
    meta: Vec<(usize, String, Metadata)>,
    frame_crc: crc32fast::Hasher,
}

fn parse_frame(raw: RawFrame, hash_keys: bool, parallel_inner: bool) -> Result<ParsedFrame> {
    let offset = raw.offset;
    ensure!(
        crc32fast::hash(&raw.data) == raw.crc,
        "journal checksum mismatch at {offset}"
    );
    let data = unpack_owned(raw.data).with_context(|| format!("invalid frame at {offset}"))?;
    let (mut key_spans, mut meta, mut pos) = (Vec::new(), Vec::new(), 0usize);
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
    let hash_one = |&(a, b): &(usize, usize)| -> Result<u64> {
        model::check_key(&data[a..b]).with_context(|| format!("invalid frame at {offset}"))?;
        Ok(fingerprint(&data[a..b]))
    };
    let hashes = if !hash_keys {
        Vec::new()
    } else if parallel_inner && key_spans.len() >= 64 {
        key_spans.par_iter().map(hash_one).collect::<Result<_>>()?
    } else {
        key_spans.iter().map(hash_one).collect::<Result<_>>()?
    };
    let mut frame_crc = crc32fast::Hasher::new();
    if meta.is_empty() {
        frame_crc.update(&data);
    } else {
        for &(a, b) in &key_spans {
            frame_crc.update(&((b - a) as u16).to_le_bytes());
            frame_crc.update(&data[a..b]);
        }
    }
    Ok(ParsedFrame {
        data,
        key_spans,
        hashes,
        meta,
        frame_crc,
    })
}

fn new_shard_buckets(expected: usize) -> Vec<Vec<(u64, SeriesId)>> {
    (0..ID_SHARDS)
        .map(|_| Vec::with_capacity(expected / ID_SHARDS))
        .collect()
}

fn decode_batch(batch: Vec<RawFrame>, hash_keys: bool) -> Result<Vec<ParsedFrame>> {
    if batch.len() >= 2 {
        batch
            .into_par_iter()
            .map(|r| parse_frame(r, hash_keys, false))
            .collect()
    } else {
        batch
            .into_iter()
            .map(|r| parse_frame(r, hash_keys, hash_keys))
            .collect()
    }
}

fn open_full(
    path: &Path,
    expected: usize,
    replicated: bool,
    identity: Option<&crate::tenant::Identity>,
    mut saved: Option<IndexImage>,
) -> Result<(Catalog, Journal)> {
    let (mut cat, mut ready_index, mut shard_entries) = (
        Catalog::with_capacity(expected),
        None,
        new_shard_buckets(expected),
    );
    let log =
        Journal::recover_bound_batched(path, SERIES, identity, !replicated, 16 << 20, |batch| {
            for mut df in decode_batch(batch, true)? {
                let (base, end) = (cat.len(), cat.len() + df.key_spans.len());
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
                for (_, name, meta) in df.meta.drain(mi..) {
                    cat.metadata.insert(name, meta);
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
    if !replicated {
        log.sync()?;
    }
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
            let (snap_through, snap_crc) = (image.through, image.prefix_crc());
            let (cat_res, scan_res) = rayon::join(
                || image.decode_catalog_speculative(),
                || -> Result<_> {
                    let (mut total, mut crc, mut metadata, mut tail_frames) =
                        (0usize, crc32fast::Hasher::new(), Vec::new(), Vec::new());
                    let log = Journal::recover_bound_batched(
                        &path,
                        SERIES,
                        identity,
                        !replicated,
                        16 << 20,
                        |batch| {
                            for mut sf in decode_batch(batch, false)? {
                                metadata.extend(sf.meta.into_iter().map(|(_, n, m)| (n, m)));
                                let (base, end) = (total, total + sf.key_spans.len());
                                if end <= snap_through {
                                    crc.combine(&sf.frame_crc);
                                } else if base < snap_through {
                                    let take = snap_through - base;
                                    for &(a, b) in &sf.key_spans[..take] {
                                        crc.update(&((b - a) as u16).to_le_bytes());
                                        crc.update(&sf.data[a..b]);
                                    }
                                    let tail = sf.key_spans.split_off(take);
                                    if !tail.is_empty() {
                                        tail_frames.push((sf.data, tail));
                                    }
                                } else if !sf.key_spans.is_empty() {
                                    tail_frames.push((sf.data, sf.key_spans));
                                }
                                total = end;
                            }
                            Ok(())
                        },
                    )?;
                    Ok((log, total, crc.finalize(), metadata, tail_frames))
                },
            );
            let (log, total_keys, prefix_crc, metadata, tail_frames) = scan_res?;
            if total_keys >= snap_through && prefix_crc == snap_crc {
                match cat_res {
                    Ok((mut cat, decoded_crc)) if decoded_crc == snap_crc => {
                        for (name, meta) in metadata {
                            cat.metadata.insert(name, meta);
                        }
                        if !tail_frames.is_empty() {
                            let tail_hashes: Vec<Vec<u64>> = tail_frames
                                .par_iter()
                                .map(|(data, spans)| {
                                    spans
                                        .iter()
                                        .map(|&(a, b)| {
                                            model::check_key(&data[a..b])?;
                                            Ok(fingerprint(&data[a..b]))
                                        })
                                        .collect::<Result<_>>()
                                })
                                .collect::<Result<_>>()?;
                            let mut shards = new_shard_buckets(total_keys - snap_through);
                            for ((data, spans), hashes) in tail_frames.iter().zip(tail_hashes) {
                                for (&(a, b), hash) in spans.iter().zip(hashes) {
                                    let key = &data[a..b];
                                    let id = cat.append_recovered_key(key)?;
                                    cat.update_key_crc_for(key);
                                    shards[id_shard_index(hash)].push((hash, id));
                                }
                            }
                            cat.populate_recovered_ids_tail(shards)?;
                            cat.finish_recovery();
                        }
                        if !replicated {
                            log.sync()?;
                        }
                        return Ok((cat, log));
                    }
                    Ok(_) => {
                        tracing::warn!("catalog snapshot CRC mismatch, falling back to full replay")
                    }
                    Err(error) => {
                        tracing::warn!(%error, "catalog snapshot decode failed, falling back to full replay")
                    }
                }
            } else {
                tracing::warn!(
                    snap_through,
                    total_keys,
                    "catalog snapshot prefix mismatch with series.log, falling back to full replay"
                );
            }
            None
        }
        other => other,
    };
    open_full(&path, expected, replicated, identity, saved)
}

pub(super) fn checkpoint_index(core: &super::Core) -> Result<()> {
    let image = core.catalog.read().index_image()?;
    if let Some(image) = image {
        super::journal::atomic_file(&core.config.data_dir, INDEX, |f| {
            Ok(f.write_all(&image.bytes)?)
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
        let (mut keys, mut rows) = (vec![], vec![]);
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
