//! Chunked, authenticated gRPC frame encoding, adaptive LZ4 compression,
//! and bounded stream decoding for cluster RPC calls and responses.
use super::{Metrics, protocol::Frame};
use crate::cluster::{config::VERSION, wire::sha256};
use anyhow::{Result, ensure};
use bytes::Bytes;
use std::sync::{Arc, atomic::Ordering::Relaxed};
use tonic::Streaming;

pub(super) const BLOCK: usize = 512 * 1024;

#[derive(Clone)]
pub(super) struct Header {
    pub(super) cluster: String,
    pub(super) layout: Bytes,
    pub(super) sender: String,
    pub(super) target: String,
    pub(super) id: Bytes,
    pub(super) millis: u64,
}

impl Header {
    pub(super) fn reverse(self) -> Self {
        Self {
            sender: self.target,
            target: self.sender,
            ..self
        }
    }

    pub(super) fn valid(&self, f: &Frame) -> bool {
        f.version == VERSION
            && self.cluster == f.cluster
            && self.sender == f.sender
            && self.target == f.target
            && self.layout == f.layout
            && self.id == f.request_id
            && self.id.len() == 16
            && self.millis == f.remaining_ms
            && (1..=120_000).contains(&self.millis)
    }
}

pub(super) fn frames(
    h: Header,
    bytes: Vec<u8>,
    m: Arc<Metrics>,
    scan: Option<bool>,
    full_sha256: bool,
    precompressed: bool,
) -> impl Iterator<Item = Frame> + Send + 'static {
    let src = Bytes::from(bytes);
    let digest = if full_sha256 {
        Some(Bytes::copy_from_slice(&sha256(&src)))
    } else {
        None
    };
    let count = src.len().div_ceil(BLOCK).max(1);
    let mut running_crc = crc32fast::Hasher::new();
    let mut try_compress = !precompressed;
    (0..count).map(move |i| {
        let last = i + 1 == count;
        let part = src.slice(i * BLOCK..((i + 1) * BLOCK).min(src.len()));
        let raw_size = part.len() as u32;
        let checksum = crc32fast::hash(&part);
        if !full_sha256 {
            running_crc.update(&part);
        }
        let packed = if try_compress && part.len() >= 1024 {
            Some(lz4_flex::block::compress(&part))
        } else {
            None
        };
        let (compressed, data) = match packed {
            Some(v) if v.len() + 32 < part.len() => (true, Bytes::from(v)),
            _ => {
                if part.len() >= 1024 {
                    // Adaptive skip: if a 512 KiB chunk did not shrink, skip futile LZ4 trials on the remaining chunks.
                    try_compress = false;
                }
                (false, part)
            }
        };
        m.bytes.fetch_add(data.len() as u64, Relaxed);
        if let Some(window) = scan {
            let counter = if window {
                &m.window_bytes
            } else {
                &m.raw_bytes
            };
            counter.fetch_add(data.len() as u64, Relaxed);
        }
        let terminal_digest = if last {
            if let Some(d) = &digest {
                d.clone()
            } else {
                Bytes::copy_from_slice(&running_crc.clone().finalize().to_le_bytes())
            }
        } else {
            Bytes::new()
        };
        Frame {
            version: VERSION,
            cluster: h.cluster.clone(),
            layout: h.layout.clone(),
            sender: h.sender.clone(),
            target: h.target.clone(),
            request_id: h.id.clone(),
            remaining_ms: h.millis,
            sent_ms: if i == 0 { crate::cluster::wall_ms() } else { 0 },
            message_size: src.len() as u32,
            sequence: i as u32,
            raw_size,
            data,
            checksum,
            last,
            sha256: terminal_digest,
            compressed,
        }
    })
}

pub(super) struct Decoder {
    pub(super) h: Header,
    data: Vec<u8>,
    running_crc: crc32fast::Hasher,
    require_sha256: bool,
    next: u32,
    pub(super) complete: bool,
    max: usize,
}

impl Decoder {
    pub(super) fn new(h: Header, max: usize, require_sha256: bool) -> Self {
        Self {
            h,
            data: Vec::new(),
            running_crc: crc32fast::Hasher::new(),
            require_sha256,
            next: 0,
            complete: false,
            max,
        }
    }

    pub(super) fn push(&mut self, f: Frame) -> Result<()> {
        ensure!(
            !self.complete && self.h.valid(&f) && self.next == f.sequence,
            "wrong RPC identity, format or sequence"
        );
        let size = f.raw_size as usize;
        ensure!(
            size <= BLOCK
                && (f.last || size == BLOCK)
                && f.data.len() <= BLOCK
                && self.data.len().saturating_add(size) <= self.max,
            "RPC size limit"
        );
        ensure!(
            f.message_size as usize <= self.max
                && (self.next == 0 || f.message_size as usize == self.max),
            "RPC declared size changed"
        );
        if self.next == 0 {
            self.max = f.message_size as usize;
            // Cap initial pre-allocation so a single truncated/forged frame
            // advertising MAX_RPC (300 MiB) cannot trigger an upfront OOM.
            self.data.reserve(self.max.min(BLOCK * 4));
        }
        let start = self.data.len();
        ensure!(
            start + size <= self.max && f.last == (start + size == self.max),
            "RPC length mismatch"
        );
        if f.compressed {
            self.data.resize(start + size, 0);
            ensure!(
                lz4_flex::block::decompress_into(&f.data, &mut self.data[start..])? == size,
                "wrong block length"
            );
        } else {
            ensure!(size == f.data.len(), "short RPC frame");
            self.data.extend_from_slice(&f.data);
        }
        let chunk = &self.data[start..];
        ensure!(
            crc32fast::hash(chunk) == f.checksum,
            "RPC checksum mismatch"
        );
        self.running_crc.update(chunk);
        self.next += 1;
        if f.last {
            if self.require_sha256 || f.sha256.len() == 32 {
                ensure!(
                    f.sha256.len() == 32 && f.sha256[..] == sha256(&self.data)[..],
                    "RPC final digest mismatch"
                );
            } else {
                ensure!(
                    f.sha256.len() == 4
                        && f.sha256[..] == self.running_crc.clone().finalize().to_le_bytes()[..],
                    "RPC final CRC digest mismatch"
                );
            }
            self.complete = true;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Vec<u8>> {
        ensure!(self.complete, "missing terminal RPC frame");
        Ok(self.data)
    }
}

pub(super) async fn receive(
    mut stream: Streaming<Frame>,
    h: Header,
    first: Option<Frame>,
    max: usize,
    require_sha256: bool,
) -> Result<Vec<u8>> {
    let mut d = Decoder::new(h, max, require_sha256);
    if let Some(frame) = first {
        d.push(frame)?;
    }
    while let Some(frame) = stream.message().await? {
        d.push(frame)?;
    }
    d.finish()
}
