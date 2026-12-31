use super::journal::{Journal, RawFrame, SERIES, le_u32};
use crate::{
    catalog::{Catalog, ID_SHARDS, IndexImage, id_shard_index},
    model::{self, Metadata, SeriesId, fingerprint},
};
use anyhow::{Context, Result, ensure};
use rayon::prelude::*;
use std::{io::Write, path::Path};

const INDEX: &str = "postings.idx";

// An empty key followed by a length above MAX_FRAME is reserved for a
// compressed dictionary block. The outer frame authenticates its scope.
const PACKED_LZ4: &[u8; 6] = b"\0\0\xff\xff\xff\xff";
const PACKED_ZSTD: &[u8; 6] = b"\0\0\xff\xff\xff\xfe";
const MAX_PACKED_INPUT: usize = 4 << 20;

pub fn append(log: &mut Journal, raw: &[u8], indexed: bool) -> Result<()> {
    if indexed && (256..=MAX_PACKED_INPUT).contains(&raw.len()) {
        let bound = zstd::zstd_safe::compress_bound(raw.len());
        let mut buf = Vec::with_capacity(10 + bound);
        buf.extend_from_slice(PACKED_ZSTD);
        buf.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        buf.resize(10 + bound, 0);
        let n = zstd::bulk::compress_to_buffer(raw, &mut buf[10..], 1)
            .context("zstd dictionary compression failed")?;
        if n + 10 < raw.len() {
            return log.append(&buf[..n + 10]);
        }
    }
    log.append(raw)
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
        zstd::bulk::decompress_to_buffer(&frame[10..], &mut unpacked)
            .context("zstd dictionary decompression failed")?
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

pub fn open(
    dir: &Path,
    expected: usize,
    fresh: bool,
    replicated: bool,
    identity: Option<&crate::tenant::Identity>,
) -> Result<(Catalog, Journal)> {
    let mut cat = Catalog::with_capacity(expected);
    let path = dir.join("series.log");
    if fresh && !path.try_exists()? {
        return Ok((
            cat,
            Journal::create(dir, "series.log", SERIES, identity, !replicated)?,
        ));
    }
    let mut saved = IndexImage::open(&dir.join(INDEX));
    let mut ready_index: Option<(IndexImage, u32)> = None;
    let per_shard_est = expected / ID_SHARDS;
    let mut shard_entries: Vec<Vec<(u64, SeriesId)>> = (0..ID_SHARDS)
        .map(|_| Vec::with_capacity(per_shard_est))
        .collect();
    // A replica is opened from a sealed image, never from a live tail.
    let log =
        Journal::recover_bound_batched(&path, SERIES, identity, !replicated, 16 << 20, |batch| {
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
