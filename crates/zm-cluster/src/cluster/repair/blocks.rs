//! Compare fixed-size ranges in verified, portable tenant files. Keep a
//! single reference block in memory regardless of the length of the export.
use super::*;
use crate::cluster::{
    snapshot::PIECE,
    wire::{RepairBlock, sha256},
};
use std::{fs::File, io::Write, os::unix::fs::FileExt, path::Path};

#[derive(Default)]
struct Reference {
    file: Option<File>,
    length: u64,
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
            bytes: Vec::new(),
        })
    }
    fn read(&mut self, offset: u64, size: usize) -> Result<Option<&[u8]>> {
        if size != PIECE || self.length.saturating_sub(offset) < PIECE as u64 {
            return Ok(None);
        }
        self.bytes.resize(PIECE, 0);
        self.file
            .as_ref()
            .context("missing reference file")?
            .read_exact_at(&mut self.bytes, offset)?;
        Ok(Some(&self.bytes))
    }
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
        let mut file = File::create_new(path)?;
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
                    file.write_all(&data)?;
                    self.report.downloaded += size as u64;
                    self.pace(size).await?;
                }
                Reply::Unchanged => {
                    file.write_all(local.context("no verified reference block")?)?;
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
        let file = File::open(path)?;
        let mut reference = Reference::open(previous)?;
        let mut offset = 0;
        let mut first = true;
        while first || offset < part.size {
            // Start with an empty offer. Only a synced offset can resume.
            let size = if first {
                0
            } else {
                (part.size - offset).min(PIECE as u64) as usize
            };
            let mut data = vec![0; size];
            file.read_exact_at(&mut data, offset)?;
            let same = reference
                .read(offset, size)?
                .is_some_and(|prior| crate::kernel::distributed::same_block(&data, prior));
            let block = if same {
                RepairBlock::CopyLocal(sha256(&data))
            } else {
                self.pace(size).await?;
                self.report.uploaded += size as u64;
                RepairBlock::Data(data)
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
