//! Compare fixed-size ranges in verified, portable tenant files. Keep only a
//! small bounded block window in memory regardless of the length of the export.
use super::*;
use crate::cluster::{
    snapshot::PIECE,
    wire::{Digest, RepairBlock, sha256},
};
use std::{collections::VecDeque, fs::File, path::Path};

/// Maximum number of `PIECE` (1 MiB) blocks read in a single `io_uring` batch.
/// Keeps in-memory buffering strictly O(1) (at most 4 MiB per file) while
/// cutting repair block read syscalls by up to 4x-8x.
const BATCH_BLOCKS: usize = 4;

#[derive(Default)]
struct Reference {
    file: Option<File>,
    length: u64,
    window_offset: u64,
    window_blocks: usize,
    bytes: Vec<u8>,
}
impl Reference {
    fn open(path: Option<&Path>) -> Result<Self> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let file = File::open(path)?;
        Ok(Self {
            length: file.metadata()?.len(),
            file: Some(file),
            window_offset: 0,
            window_blocks: 0,
            bytes: Vec::new(),
        })
    }
    fn has_block(&self, offset: u64, size: usize) -> bool {
        self.file.is_some() && size == PIECE && self.length.saturating_sub(offset) >= PIECE as u64
    }
    fn read(&mut self, offset: u64, size: usize) -> Result<Option<&[u8]>> {
        if !self.has_block(offset, size) {
            return Ok(None);
        }
        if self.window_blocks > 0
            && let Some(rel) = offset.checked_sub(self.window_offset)
            && rel.is_multiple_of(PIECE as u64)
        {
            let idx = (rel / PIECE as u64) as usize;
            if idx < self.window_blocks {
                let start = idx * PIECE;
                return Ok(Some(&self.bytes[start..start + PIECE]));
            }
        }
        let avail_blocks = ((self.length - offset) / PIECE as u64) as usize;
        let count = avail_blocks.min(BATCH_BLOCKS);
        self.window_blocks = 0;
        self.bytes.resize(count * PIECE, 0);
        let file = self.file.as_ref().context("missing reference file")?;
        let mut spans = Vec::with_capacity(count);
        let mut rest = self.bytes.as_mut_slice();
        for i in 0..count {
            let (chunk, tail) = rest.split_at_mut(PIECE);
            spans.push(zm_core::io_uring::ReadSpan {
                offset: offset + (i * PIECE) as u64,
                buf: chunk,
            });
            rest = tail;
        }
        zm_core::io_uring::read_batch(file, &mut spans)?;
        self.window_offset = offset;
        self.window_blocks = count;
        Ok(Some(&self.bytes[..PIECE]))
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PreparedBlock {
    CopyLocal(Digest),
    Data(Vec<u8>),
}

/// Batched upload reader that prefetches up to [`BATCH_BLOCKS`] contiguous source
/// blocks together with any matching local reference blocks in ONE
/// `zm_core::io_uring::read_batch_multi` syscall.
struct UploadReader {
    file: File,
    size: u64,
    reference: Reference,
    queued: VecDeque<(u64, usize, PreparedBlock)>,
}

impl UploadReader {
    fn open(path: &Path, size: u64, previous: Option<&Path>) -> Result<Self> {
        Ok(Self {
            file: File::open(path)?,
            size,
            reference: Reference::open(previous)?,
            queued: VecDeque::with_capacity(BATCH_BLOCKS),
        })
    }

    fn next_block(&mut self, offset: u64, size: usize) -> Result<PreparedBlock> {
        if size == 0 {
            return Ok(PreparedBlock::Data(Vec::new()));
        }
        if let Some((q_off, q_len, _)) = self.queued.front()
            && *q_off == offset
            && *q_len == size
            && let Some((_, _, block)) = self.queued.pop_front()
        {
            return Ok(block);
        }
        self.fill_batch(offset, size)?;
        let (_, _, block) = self
            .queued
            .pop_front()
            .context("missing prefetched repair upload block")?;
        Ok(block)
    }

    fn fill_batch(&mut self, offset: u64, size: usize) -> Result<()> {
        self.queued.clear();
        let mut data_blocks: Vec<(u64, Vec<u8>)> = Vec::with_capacity(BATCH_BLOCKS);
        let mut cur = offset;
        let mut first_size = Some(size);
        while data_blocks.len() < BATCH_BLOCKS && cur < self.size {
            let blk_size = first_size
                .take()
                .unwrap_or_else(|| (self.size - cur).min(PIECE as u64) as usize);
            if blk_size == 0 {
                break;
            }
            data_blocks.push((cur, vec![0u8; blk_size]));
            cur += blk_size as u64;
        }
        if data_blocks.is_empty() {
            return Ok(());
        }

        let mut ref_flags = [false; BATCH_BLOCKS];
        let mut ref_offsets = [0u64; BATCH_BLOCKS];
        let mut ref_count = 0usize;
        for (i, (blk_off, blk_data)) in data_blocks.iter().enumerate() {
            if self.reference.has_block(*blk_off, blk_data.len()) {
                ref_flags[i] = true;
                ref_offsets[ref_count] = *blk_off;
                ref_count += 1;
            }
        }
        self.reference.bytes.resize(ref_count * PIECE, 0);
        self.reference.window_blocks = 0;

        {
            let mut spans = Vec::with_capacity(data_blocks.len() + ref_count);
            for (blk_off, blk_data) in &mut data_blocks {
                spans.push(zm_core::io_uring::MultiReadSpan {
                    file: &self.file,
                    offset: *blk_off,
                    buf: blk_data.as_mut_slice(),
                });
            }
            if ref_count > 0 {
                let ref_file = self
                    .reference
                    .file
                    .as_ref()
                    .context("missing reference file")?;
                let mut rest = self.reference.bytes.as_mut_slice();
                for &ref_off in &ref_offsets[..ref_count] {
                    let (chunk, tail) = rest.split_at_mut(PIECE);
                    spans.push(zm_core::io_uring::MultiReadSpan {
                        file: ref_file,
                        offset: ref_off,
                        buf: chunk,
                    });
                    rest = tail;
                }
            }
            zm_core::io_uring::read_batch_multi(&mut spans)?;
        }

        let mut ref_idx = 0usize;
        for (i, (blk_off, blk_data)) in data_blocks.into_iter().enumerate() {
            let blk_len = blk_data.len();
            let same = if ref_flags[i] {
                let start = ref_idx * PIECE;
                ref_idx += 1;
                crate::kernel::distributed::same_block(
                    &blk_data,
                    &self.reference.bytes[start..start + PIECE],
                )
            } else {
                false
            };
            let prepared = if same {
                PreparedBlock::CopyLocal(sha256(&blk_data))
            } else {
                PreparedBlock::Data(blk_data)
            };
            self.queued.push_back((blk_off, blk_len, prepared));
        }
        Ok(())
    }
}

fn write_fetch_block(file: &File, bytes: &[u8]) -> Result<()> {
    zm_core::io_uring::write_all_and_sync(file, bytes, false)?;
    Ok(())
}

impl Repair<'_> {
    async fn block_call(&self, node: NodeId, call: Call) -> Result<Reply> {
        loop {
            ensure!(Instant::now() < self.end, "repair block deadline");
            match self
                .c
                .net
                .call(node, &call, self.c.deadline().min(self.end))
                .await?
            {
                Reply::Pending => sleep(Duration::from_millis(15)).await,
                reply => return Ok(reply),
            }
        }
    }

    pub(super) async fn fetch(
        &mut self,
        node: NodeId,
        id: Id,
        tenant: TenantId,
        part: &Piece,
        path: &Path,
        previous: Option<&Path>,
    ) -> Result<()> {
        let file = File::create_new(path)?;
        let mut reference = Reference::open(previous)?;
        let mut offset = 0;
        while offset < part.size {
            let size = (part.size - offset).min(PIECE as u64) as usize;
            let local = reference.read(offset, size)?;
            let call = Call::Fetch {
                id,
                tenant,
                offset,
                known: local.map(sha256),
            };
            match self
                .block_call(node, call)
                .await
                .with_context(|| format!("fetch from node {node} at byte {offset}"))?
            {
                Reply::Data(data) => {
                    ensure!(data.len() == size, "invalid repair response");
                    write_fetch_block(&file, &data)?;
                    self.report.downloaded += size as u64;
                    self.pace(size).await?;
                }
                Reply::Unchanged => {
                    write_fetch_block(&file, local.context("no verified reference block")?)?;
                    self.report.download_reused += size as u64;
                }
                _ => bail!("missing repair block"),
            }
            offset += size as u64;
        }
        file.sync_all()?;
        part.verify(path)
    }

    pub(super) async fn upload(
        &mut self,
        node: NodeId,
        id: Id,
        tenant: TenantId,
        part: &Piece,
        path: &Path,
        previous: Option<&Path>,
    ) -> Result<()> {
        let mut reader = UploadReader::open(path, part.size, previous)?;
        let mut offset = 0;
        let mut first = true;
        while first || offset < part.size {
            // Start with an empty offer. Only a synced offset can resume.
            let size = if first {
                0
            } else {
                (part.size - offset).min(PIECE as u64) as usize
            };
            let (block, same) = match reader.next_block(offset, size)? {
                PreparedBlock::CopyLocal(digest) => (RepairBlock::CopyLocal(digest), true),
                PreparedBlock::Data(data) => {
                    self.pace(size).await?;
                    self.report.uploaded += size as u64;
                    (RepairBlock::Data(data), false)
                }
            };
            let call = Call::Upload {
                id,
                tenant,
                part: part.clone(),
                offset,
                block,
            };
            let Reply::Offset(pos) = self
                .block_call(node, call)
                .await
                .with_context(|| format!("upload to node {node} at byte {offset}"))?
            else {
                bail!("invalid repair acknowledgement")
            };
            ensure!(
                pos <= part.size && (first || pos == offset + size as u64),
                "invalid repair offset"
            );
            if first {
                self.report.resumed += pos;
            } else if same {
                self.report.upload_reused += size as u64;
            }
            first = false;
            offset = pos;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::io_test;
    use zm_core::io_uring::{self, IoEngine};

    fn pattern_block(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| ((i.wrapping_mul(37) ^ (i >> 7) ^ (seed as usize)) & 0xff) as u8)
            .collect()
    }

    #[test]
    fn repair_blocks_read_write_parity_across_uring_and_posix() -> Result<()> {
        let _lock = io_test::lock();
        let dir = tempfile::tempdir()?;

        // 5 full PIECE blocks + 1337-byte tail (> BATCH_BLOCKS = 4) to exercise multi-window batching.
        let blocks: Vec<Vec<u8>> = vec![
            pattern_block(0x11, PIECE),
            pattern_block(0x22, PIECE),
            pattern_block(0x33, PIECE),
            pattern_block(0x44, PIECE),
            pattern_block(0x55, PIECE),
            pattern_block(0x66, 1337),
        ];
        let mut src_bytes = Vec::with_capacity(5 * PIECE + 1337);
        for b in &blocks {
            src_bytes.extend_from_slice(b);
        }
        // Reference matches blocks 0, 2, 4; differs on blocks 1, 3; has a shorter tail.
        let mut ref_bytes = Vec::with_capacity(5 * PIECE + 256);
        ref_bytes.extend_from_slice(&blocks[0]);
        ref_bytes.extend_from_slice(&pattern_block(0x99, PIECE));
        ref_bytes.extend_from_slice(&blocks[2]);
        ref_bytes.extend_from_slice(&pattern_block(0xAA, PIECE));
        ref_bytes.extend_from_slice(&blocks[4]);
        ref_bytes.extend_from_slice(&pattern_block(0xBB, 256));

        let src_path = dir.path().join("source.zmt");
        let ref_path = dir.path().join("reference.zmt");
        std::fs::write(&src_path, &src_bytes)?;
        std::fs::write(&ref_path, &ref_bytes)?;

        let mut engine_outcomes = Vec::new();
        for &engine in io_test::engines() {
            let _guard = io_test::EngineGuard::set(engine).map_err(anyhow::Error::msg)?;

            // 1. Batched Reference::read + fetch block writes.
            let out_path = dir.path().join(format!("fetched-{engine}.zmt"));
            let out_file = File::create_new(&out_path)?;
            let mut reference = Reference::open(Some(&ref_path))?;

            let before_ref = io_uring::metrics();
            let mut offset = 0u64;
            let mut ref_hits = Vec::new();
            while offset < src_bytes.len() as u64 {
                let size = (src_bytes.len() as u64 - offset).min(PIECE as u64) as usize;
                let local = reference.read(offset, size)?;
                let src_slice = &src_bytes[offset as usize..offset as usize + size];
                if let Some(prior) = local {
                    let matched = prior == src_slice;
                    ref_hits.push(Some(matched));
                    write_fetch_block(&out_file, if matched { prior } else { src_slice })?;
                } else {
                    ref_hits.push(None);
                    write_fetch_block(&out_file, src_slice)?;
                }
                offset += size as u64;
            }
            out_file.sync_all()?;
            let after_ref = io_uring::metrics();
            assert_eq!(
                ref_hits,
                vec![
                    Some(true),
                    Some(false),
                    Some(true),
                    Some(false),
                    Some(true),
                    None
                ]
            );
            assert_eq!(std::fs::read(&out_path)?, src_bytes);

            if engine == IoEngine::Uring {
                let read_ops = after_ref.read_ops - before_ref.read_ops;
                let write_ops = after_ref.write_ops - before_ref.write_ops;
                let submissions = after_ref.submissions - before_ref.submissions;
                let enters = after_ref.enters - before_ref.enters;
                assert!(
                    read_ops >= 5,
                    "expected >= 5 reference reads, got {read_ops}"
                );
                assert!(
                    write_ops >= 6,
                    "expected >= 6 fetch writes, got {write_ops}"
                );
                assert!(
                    submissions >= enters && submissions - enters >= 3,
                    "expected 4-block Reference read_batch to save >= 3 enters (submissions={submissions}, enters={enters})"
                );
            }

            // 2. UploadReader with reference (multi-file read_batch_multi) + empty resume probe.
            let mut uploader =
                UploadReader::open(&src_path, src_bytes.len() as u64, Some(&ref_path))?;
            assert_eq!(uploader.next_block(0, 0)?, PreparedBlock::Data(Vec::new()));

            let before_up = io_uring::metrics();
            let mut prepared = Vec::new();
            let mut up_off = 0u64;
            while up_off < src_bytes.len() as u64 {
                let size = (src_bytes.len() as u64 - up_off).min(PIECE as u64) as usize;
                prepared.push(uploader.next_block(up_off, size)?);
                up_off += size as u64;
            }
            let after_up = io_uring::metrics();

            if engine == IoEngine::Uring {
                let read_ops = after_up.read_ops - before_up.read_ops;
                let submissions = after_up.submissions - before_up.submissions;
                let enters = after_up.enters - before_up.enters;
                // Wave 1: 4 src + 4 ref = 8 spans in 1 enter; Wave 2: 2 src + 1 ref = 3 spans in 1 enter.
                assert!(
                    read_ops >= 11,
                    "expected >= 11 upload read_ops, got {read_ops}"
                );
                assert!(
                    submissions >= enters && submissions - enters >= 9,
                    "expected multi-file read_batch_multi to save >= 9 enters (submissions={submissions}, enters={enters})"
                );
            }

            assert_eq!(prepared.len(), 6);
            assert_eq!(prepared[0], PreparedBlock::CopyLocal(sha256(&blocks[0])));
            assert_eq!(prepared[1], PreparedBlock::Data(blocks[1].clone()));
            assert_eq!(prepared[2], PreparedBlock::CopyLocal(sha256(&blocks[2])));
            assert_eq!(prepared[3], PreparedBlock::Data(blocks[3].clone()));
            assert_eq!(prepared[4], PreparedBlock::CopyLocal(sha256(&blocks[4])));
            assert_eq!(prepared[5], PreparedBlock::Data(blocks[5].clone()));

            // 3. Mid-file resume without reference file (`previous = None`).
            let mut resumed = UploadReader::open(&src_path, src_bytes.len() as u64, None)?;
            let mut resumed_bytes = Vec::new();
            let mut r_off = (2 * PIECE) as u64;
            while r_off < src_bytes.len() as u64 {
                let size = (src_bytes.len() as u64 - r_off).min(PIECE as u64) as usize;
                let PreparedBlock::Data(chunk) = resumed.next_block(r_off, size)? else {
                    bail!("unexpected CopyLocal without reference file");
                };
                resumed_bytes.extend_from_slice(&chunk);
                r_off += size as u64;
            }
            assert_eq!(resumed_bytes, src_bytes[2 * PIECE..]);

            engine_outcomes.push((prepared, resumed_bytes));
        }

        if engine_outcomes.len() == 2 {
            assert_eq!(
                engine_outcomes[0], engine_outcomes[1],
                "repair upload/fetch parity must match identically between Uring and Posix"
            );
        }
        Ok(())
    }
}
