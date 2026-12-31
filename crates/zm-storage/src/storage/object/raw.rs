//! Raw objects keep the original compressed ZMS page layout. Only the
//! footer, sparse series index and page digests are required on local disk.
//! Uploads, rebinds and scrubs stream bounded ranges off the writer thread.
use super::{Binding, Budget, Hash, Header, RawIntent, RawPart, Reference, publish};
use crate::{
    codec::{self as wire, Id, sha256},
    config::Config,
    storage::{
        Core,
        checkpoint::Manifest,
        segment::{Part, Segment},
    },
};
use anyhow::{Context, Result, ensure};
use ring::digest::{Context as Sha, SHA256};
use std::{collections::VecDeque, fs::File, sync::Arc};

// Bounded to one materialization, never shared with an interactive query.
// Predecessor lookups interleave a small number of raw segments. Reading
// adjacent pages together avoids a network round trip per 512 values.
#[derive(Default)]
pub(super) struct ReadAhead(VecDeque<(Hash, u64, bytes::Bytes)>);

impl ReadAhead {
    fn page(&mut self, src: &Source, offset: u64, hash: Hash, out: &mut [u8]) -> Result<()> {
        const EXTENT: u64 = 512 << 10;
        let r = &src.part.object;
        let end = offset
            .checked_add(out.len() as u64)
            .context("raw range overflow")?;
        ensure!(end <= r.offset, "raw page outside data section");
        if let Some((_, first, bytes)) = self.0.iter().find(|(digest, first, bytes)| {
            *digest == r.digest && *first <= offset && end - *first <= bytes.len() as u64
        }) {
            let start = (offset - *first) as usize;
            let data = &bytes[start..start + out.len()];
            ensure!(sha256(data) == hash, "damaged raw archive page");
            out.copy_from_slice(data);
            return Ok(());
        }
        let b = &src.binding;
        let limit = r.offset.min(offset.saturating_add(EXTENT).max(end));
        let data = b.wait(b.raw_range(r, offset..limit))?;
        ensure!(
            sha256(&data[..out.len()]) == hash,
            "damaged raw archive page"
        );
        out.copy_from_slice(&data[..out.len()]);
        if data.len() as u64 <= EXTENT {
            if self.0.len() == 4 {
                self.0.pop_front();
            }
            self.0.push_back((r.digest, offset, data));
        }
        Ok(())
    }
}

pub(in crate::storage) fn start_hash(header: &Header) -> Result<Sha> {
    let mut sha = Sha::new(&SHA256);
    sha.update(&wire::encode(header)?);
    Ok(sha)
}
fn proof(index: &[u8], hashes: &[Hash]) -> Hash {
    let mut ctx = Sha::new(&SHA256);
    ctx.update(&(index.len() as u64).to_le_bytes());
    ctx.update(index);
    for page in hashes {
        ctx.update(page)
    }
    ctx.finish().as_ref().try_into().unwrap()
}
pub(in crate::storage) fn describe(
    header: Header,
    index: Vec<u8>,
    hashes: Vec<Hash>,
    size: u64,
    digest: Hash,
) -> Result<RawPart> {
    let offset = size
        .checked_sub(index.len() as u64)
        .context("bad raw index length")?;
    let object = Arc::new(Reference {
        header,
        digest,
        index: proof(&index, &hashes),
        offset,
        size,
    });
    Ok(RawPart {
        object,
        index,
        hashes,
    })
}
pub(in crate::storage) struct Source {
    pub part: Arc<RawPart>,
    pub(super) binding: Arc<Binding>,
    pub(super) memory: u64,
}
impl Source {
    pub(in crate::storage) fn new(c: &Config, part: Arc<RawPart>) -> Result<Self> {
        let binding = c
            .archive
            .clone()
            .context("raw object needs an active storage binding")?;
        binding.check(&part.object)?;
        Ok(Self {
            binding,
            part,
            memory: (c.query_memory_mib as u64) << 20,
        })
    }
    pub(in crate::storage) fn validate(&self, p: &Part) -> Result<()> {
        let r = &self.part.object;
        ensure!(
            r.header.format == 4
                && r.header.first == p.min
                && r.header.last == p.max
                && r.size == p.size
                && self.part.index.len() >= 20
                && r.size - r.offset == self.part.index.len() as u64
                && proof(&self.part.index, &self.part.hashes) == r.index,
            "raw archive index mismatch"
        );
        Ok(())
    }
    pub(in crate::storage) fn page(
        &self,
        page: usize,
        offset: u64,
        decoded: u64,
        budget: Option<&Budget>,
        out: &mut [u8],
    ) -> Result<()> {
        let hash = *self.part.hashes.get(page).context("missing page digest")?;
        match budget {
            Some(budget) => match &budget.ahead {
                Some(cache) => cache.lock().page(self, offset, hash, out),
                None => self.query_page(hash, offset, decoded, budget, out),
            },
            None => {
                let b = &self.binding;
                let r = &self.part.object;
                let data = b.wait(b.raw_range(r, offset..offset + out.len() as u64))?;
                ensure!(sha256(&data) == hash, "damaged raw archive page");
                out.copy_from_slice(&data);
                Ok(())
            }
        }
    }
}

pub(super) fn valid(core: &Core, b: &Binding, m: &Manifest, i: &RawIntent, now: i64) -> bool {
    let r = &i.part.object;
    let h = &r.header;
    let storage = &core.config.raw_storage;
    let previous = m.book.raw.get(&i.file).map(|v| v.object.digest);
    storage.remote()
        && !core.config.retention_hold
        && i.epoch == b.record.auth_epoch
        && h.policy == core.config.policy_version
        && h.generation == m.book.generation.saturating_add(1)
        && h.binding == b.name()
        && h.binding_version == b.record.binding_version
        && h.format == 4
        && h.contributions == core.replicated
        && b.check(r).is_ok()
        && previous == i.replacing
        && !m.book.retired.contains_key(&super::hex(&r.digest))
        && m.parts.iter().any(|p| {
            p.file == i.file
                && p.count > 0
                && p.size == r.size
                && p.min == h.first
                && p.max == h.last
                && (previous.is_some()
                    || p.max <= now.saturating_sub(storage.evict_after.as_millis() as i64))
        })
        && publish::fits(m, r.size, previous, core.config.quotas.remote_bytes)
}

pub(super) fn candidate(
    core: &Core,
    b: &Binding,
    m: &Manifest,
    now: i64,
) -> Result<Option<(RawIntent, Option<File>)>> {
    let policy = &core.config.raw_storage;
    if !policy.remote() || core.config.retention_hold {
        return Ok(None);
    }
    let cutoff = now.saturating_sub(policy.evict_after.as_millis() as i64);
    for p in &m.parts {
        let prior = m.book.raw.get(&p.file);
        if p.count == 0
            || prior.map_or(p.max > cutoff, |o| {
                let r = &o.object;
                (r.header.binding == b.name()
                    && r.header.binding_version == b.record.binding_version)
                    || m.book.pinned(&r.digest)
            })
        {
            continue;
        }
        let replacing = prior.map(|v| v.object.digest);
        ensure!(
            publish::fits(m, p.size, replacing, core.config.quotas.remote_bytes),
            super::ColdFailure::Quota
        );
        let header = Header {
            format: 4,
            identity: b.scope.clone(),
            tier: "raw".into(),
            policy: b.record.policy_version,
            binding: b.name().into(),
            binding_version: b.record.binding_version,
            generation: m.book.generation + 1,
            upload: Id::new().bytes(),
            step: 1,
            first: p.min,
            last: p.max,
            contributions: core.replicated,
        };
        let (file, part) = if let Some(old) = prior {
            let mut h = old.as_ref().clone();
            let mut r = (*h.object).clone();
            r.digest = b.wait(b.raw_digest(&r, &header))?;
            r.header = header;
            h.object = Arc::new(r);
            (None, h)
        } else {
            let Some(seg) = core
                .view
                .read()
                .segments
                .iter()
                .find(|s| s.part.file == p.file && s.local())
                .cloned()
            else {
                continue;
            };
            let (file, part) = seg.archive_source(header)?;
            (Some(file), part)
        };
        let part = Arc::new(part);
        // Parse and check the durable index before creating any provider key.
        Segment::remote(p.clone(), Source::new(&core.config, part.clone())?)?;
        return Ok(Some((
            RawIntent {
                file: p.file.clone(),
                part,
                epoch: b.record.auth_epoch,
                replacing,
            },
            file,
        )));
    }
    Ok(None)
}
