use super::super::{Pool, format};
use super::*;
use crate::{
    config::Config,
    model,
    storage::{
        checkpoint::{self, Manifest},
        codec, dictionary,
        journal::Journal,
        rollup::StoredTier,
        segment,
    },
    tenant::routing,
};
use std::{collections::BTreeMap, io::BufWriter, sync::Arc};

/// The local WAL contains the source records and verified references.
/// Object bodies use the independent archive.
pub struct Plan {
    stage: Stage,
    pub parts: Vec<Piece>,
    pub metadata: Meta,
}
impl Plan {
    pub fn path(&self, shard: u32) -> PathBuf {
        Bundle::part(self.stage.path(), shard)
    }
}

struct Source {
    file: BufReader<File>,
    remap: Vec<(u32, u32, Hash)>,
    next: Frame,
}
impl Source {
    fn key(&self) -> Option<(&str, i64)> {
        if let Frame::Window { tier, end, .. } = &self.next {
            Some((tier, *end))
        } else {
            None
        }
    }
}
struct Target {
    cfg: Config,
    file: BufWriter<File>,
    count: u32,
    generation: u64,
    remote_bytes: u64,
}
impl Target {
    fn window(
        &mut self,
        name: &str,
        end: i64,
        remote: bool,
        mut columns: Vec<Column>,
        root: Hash,
        replicated: bool,
    ) -> Result<()> {
        let tier = self
            .cfg
            .tiers
            .iter()
            .find(|t| t.name == name)
            .context("unknown restore tier")?;
        let step = tier.interval.as_millis() as i64;
        ensure!(
            end.rem_euclid(step) == 0 && (!remote || tier.storage.remote()),
            "wrong tier interval or storage"
        );
        columns.sort_unstable_by_key(|col| col.id);
        ensure!(
            columns.windows(2).all(|p| p[0].id < p[1].id),
            "duplicate contribution"
        );
        // Each storage node stages its own remote windows from local
        // columns. A gateway never creates a shared object reference.
        if remote && !replicated {
            let b = self
                .cfg
                .archive
                .as_ref()
                .context("restore requires target binding")?;
            self.generation += 1;
            let identity = b.scope.clone();
            let upload = wire::sha256(&wire::encode(&(root, &identity, name, end))?);
            let h = super::super::Header {
                format: 3,
                identity,
                tier: name.into(),
                policy: self.cfg.policy_version,
                binding: b.name().into(),
                binding_version: b.record.binding_version,
                generation: self.generation,
                upload: upload[..16].try_into().unwrap(),
                first: end,
                last: end,
                step,
                contributions: replicated,
            };
            let mut builder = format::Builder::new(h, b.pool.limits.archive_block_kib << 10)?;
            for c in columns {
                builder.add(end, c)?;
            }
            let (r, bytes) = builder.finish()?;
            self.remote_bytes = self
                .remote_bytes
                .checked_add(r.size)
                .context("restore capacity exceeded")?;
            ensure!(
                self.cfg
                    .quotas
                    .remote_bytes
                    .is_none_or(|n| n >= self.remote_bytes)
                    && self.cfg.quotas.temporary_bytes.is_none_or(|n| n >= r.size),
                "target archive quota exceeded"
            );
            b.wait(b.install(&r, bytes.into()))
                .map_err(|_| anyhow::anyhow!("target object verification failed"))?;
            write_frame(&mut self.file, &Frame::Object(Box::new(r)))?;
        } else {
            // Large local windows are streamed as a sequence of parts.
            let mut part = Vec::new();
            let mut n = 0;
            for c in columns {
                n += c.key.len() + c.data.len() + 64;
                part.push(c);
                if n >= 1 << 20 {
                    write_frame(
                        &mut self.file,
                        &Frame::Window {
                            tier: name.into(),
                            end,
                            remote: false,
                            columns: std::mem::take(&mut part),
                        },
                    )?;
                    n = 0;
                }
            }
            if !part.is_empty() || n == 0 {
                write_frame(
                    &mut self.file,
                    &Frame::Window {
                        tier: name.into(),
                        end,
                        remote: false,
                        columns: part,
                    },
                )?;
            }
        }
        Ok(())
    }
}

impl Bundle {
    pub fn plan(
        &self,
        target: &Record,
        base: &Config,
        count: u32,
        replicated: bool,
        pool: &Arc<Pool>,
        valid: impl Fn() -> bool,
    ) -> Result<Plan> {
        ensure!(
            self.root.record.id() != target.id()
                // Projected single-node windows cannot be split back into
                // their original contributions. Raw rows have no such dependency.
                && (self.root.replicated == replicated || target.tenant.policy.tiers.is_empty())
                && target.tenant.policy == self.root.record.tenant.policy
                && count.is_power_of_two(),
            "restore requires a fresh tenant and matching tier semantics"
        );
        let stage = Stage::begin(self.dir.parent().unwrap(), target.id())?;
        let mut outputs = Vec::new();
        let mut sources = Vec::new();
        let mut meta = None;
        let mut retained = i64::MIN;
        let mut sealed = i64::MIN;
        let mut total = 0u64;
        for i in 0..self.root.shards.len() {
            let mut file = BufReader::new(File::open(Self::part(&self.dir, i as u32))?);
            let h = read_header(&mut file)?;
            self.root.check(&h, i as u32)?;
            ensure!(
                meta.get_or_insert_with(|| h.metadata.clone()) == &h.metadata,
                "inconsistent source metadata"
            );
            retained = retained.max(h.retained);
            sealed = sealed.max(h.sealed);
            total = total
                .checked_add(u64::from(h.series))
                .context("series count overflow")?;
            sources.push((file, h.series));
        }
        ensure!(
            target
                .tenant
                .quotas
                .registered_series
                .is_none_or(|limit| total <= limit),
            "target series quota exceeded"
        );
        let metadata = meta.context("missing tenant shards")?;
        if replicated {
            ensure!(
                wire::serialized_size(&metadata)? <= (4 * 1024 * 1024 - 4096) as u64,
                crate::storage::WriteError::MetadataTooLarge
            );
        }
        for shard in 0..count {
            let mut cfg = target.engine(base, shard, count);
            if replicated {
                cfg.series_reservation = None;
                cfg.quotas.new_series_per_second = None;
            }
            pool.attach(&mut cfg, target)?;
            let mut file = BufWriter::new(File::create_new(Self::part(stage.path(), shard))?);
            write_frame(
                &mut file,
                &Frame::Start(Header {
                    identity: cfg.identity.clone().unwrap(),
                    replicated,
                    policy: cfg.policy_version,
                    metadata: metadata.clone(),
                    retained,
                    sealed,
                    series: 0,
                }),
            )?;
            outputs.push(Target {
                cfg,
                file,
                count: 0,
                generation: 0,
                remote_bytes: 0,
            });
        }
        let mut cursors = Vec::new();
        let mut scratch = Vec::new();
        for (index, (mut file, n)) in sources.into_iter().enumerate() {
            let mut remap = Vec::new();
            let next = loop {
                ensure!(valid(), "restore authorization expired");
                let frame = read_frame(&mut file)?;
                let Frame::Rows(rows) = frame else {
                    break frame;
                };
                let mut batches = BTreeMap::<u32, Vec<Series>>::new();
                for row in rows {
                    model::check_key(&row.key)?;
                    ensure!(
                        routing::shard_for_layout(
                            self.root.record.id(),
                            &row.key,
                            self.root.shards.len() as u32,
                            &mut scratch,
                            if self.root.version == 3 { 2 } else { 4 }
                        ) == index as u32,
                        "misrouted source series"
                    );
                    let shard = routing::shard(target.id(), &row.key, count, &mut scratch);
                    let out = &mut outputs[shard as usize];
                    remap.push((
                        shard,
                        out.count,
                        wire::sha256(&wire::encode(&(&row.key, row.order))?),
                    ));
                    out.count += 1;
                    ensure!(
                        out.count as usize
                            <= out
                                .cfg
                                .series_reservation
                                .unwrap_or(out.cfg.max_series)
                                .min(out.cfg.max_series),
                        "target series quota exceeded"
                    );
                    batches.entry(shard).or_default().push(row);
                }
                for (dst, rows) in batches {
                    write_frame(&mut outputs[dst as usize].file, &Frame::Rows(rows))?;
                }
            };
            ensure!(remap.len() == n as usize, "missing source series");
            cursors.push(Source { file, remap, next });
        }
        // All source runs are sorted by (tier, end). Merge one window at
        // a time. The stable order token follows the original stream, even
        // when several source shards now map to the same target shard.
        while let Some((tier, end)) = cursors
            .iter()
            .filter_map(Source::key)
            .min()
            .map(|(t, e)| (t.to_owned(), e))
        {
            let mut remote = false;
            let mut groups = BTreeMap::<u32, Vec<Column>>::new();
            for c in &mut cursors {
                while c.key() == Some((&tier, end)) {
                    ensure!(valid(), "restore authorization expired");
                    let next = read_frame(&mut c.file)?;
                    let Frame::Window {
                        columns,
                        remote: cold,
                        ..
                    } = std::mem::replace(&mut c.next, next)
                    else {
                        unreachable!()
                    };
                    remote |= cold;
                    for mut col in columns {
                        let &(shard, id, hash) = c
                            .remap
                            .get(col.id as usize)
                            .context("unknown backup series")?;
                        ensure!(
                            wire::sha256(&wire::encode(&(&col.key, col.order))?) == hash,
                            "wrong contribution identity"
                        );
                        col.id = id;
                        groups.entry(shard).or_default().push(col);
                    }
                }
            }
            for (shard, out) in outputs.iter_mut().enumerate() {
                let columns = groups.remove(&(shard as u32)).unwrap_or_default();
                out.window(&tier, end, remote, columns, self.digest, replicated)?;
            }
        }
        for (idx, mut c) in cursors.into_iter().enumerate() {
            ensure!(matches!(c.next, Frame::End), "invalid source backup frames");
            check_end(&mut c.file)?;
            self.root.shards[idx].verify(&Self::part(&self.dir, idx as u32))?;
        }
        let mut parts = Vec::new();
        for (shard, mut out) in outputs.into_iter().enumerate() {
            write_frame(&mut out.file, &Frame::End)?;
            out.file.flush()?;
            out.file.get_ref().sync_all()?;
            let part = Piece::inspect(&Self::part(stage.path(), shard as u32))?;
            ensure!(
                out.cfg
                    .quotas
                    .temporary_bytes
                    .is_none_or(|n| n >= part.size),
                "restore staging quota exceeded"
            );
            parts.push(part);
        }
        Ok(Plan {
            stage,
            parts,
            metadata,
        })
    }
}

pub struct Installed {
    pub orders: Orders,
    pub sealed: i64,
}
/// Deterministic local reconstruction. This path has no network dependencies,
/// including when a storage node must replay the WAL after a crash.
pub fn install(
    source: &Path,
    piece: &Piece,
    cfg: &Config,
    dst: &Path,
    replicated: bool,
    indexed: bool,
) -> Result<Installed> {
    install_scoped(source, piece, cfg, dst, replicated, indexed, None)
}
#[allow(clippy::too_many_arguments)]
pub fn install_scoped(
    source: &Path,
    piece: &Piece,
    cfg: &Config,
    dst: &Path,
    replicated: bool,
    indexed: bool,
    relocate: Option<(&str, Meta)>,
) -> Result<Installed> {
    piece.verify(source)?;
    let mut input = BufReader::new(File::open(source)?);
    let mut h = read_header(&mut input)?;
    if let Some((cluster, metadata)) = relocate {
        ensure!(h.identity.cluster == cluster, "wrong backup source cluster");
        h.identity.cluster = cfg
            .identity
            .as_ref()
            .context("unbound restore target")?
            .cluster
            .clone();
        h.metadata = metadata;
    }
    ensure!(
        cfg.identity.as_ref() == Some(&h.identity)
            && h.replicated == replicated
            && h.policy == cfg.policy_version,
        "target restore identity mismatch"
    );
    let mut m = Manifest::default();
    m.identity = Some(h.identity.clone());
    m.retained_from = (h.retained != i64::MIN).then_some(h.retained);
    m.book.sealed_before = h.sealed;
    let mut defs = Journal::new_bound(dst, "series.log", journal::SERIES, Some(&h.identity))?;
    let mut bytes = Vec::new();
    let mut orders = Orders::default();
    let mut latest = Vec::new();
    let mut next = None;
    let mut raw = None;
    let mut scratch = Vec::new();
    let prefix = segment::generate(dst, "prefix-restore.zms".into(), 0, |boundary| {
        raw = Some(segment::generate(
            dst,
            "retained-restore.zms".into(),
            0,
            |builder| {
                loop {
                    let frame = read_frame(&mut input)?;
                    let Frame::Rows(rows) = frame else {
                        next = Some(frame);
                        break;
                    };
                    for row in rows {
                        let id = u32::try_from(orders.len())?;
                        model::check_key(&row.key)?;
                        ensure!(
                            routing::group_shard(
                                h.identity.tenant,
                                &row.key,
                                cfg.shards,
                                &mut scratch,
                                cfg.cluster_ha.as_ref()
                            ) == h.identity.shard,
                            "wrong target shard"
                        );
                        orders.push(row.order);
                        latest.push(row.last);
                        dictionary::define(&mut bytes, &row.key);
                        if bytes.len() >= 1 << 20 {
                            dictionary::append(&mut defs, &bytes, indexed)?;
                            bytes.clear();
                        }
                        if let Some(point) = row.boundary {
                            boundary.add(id, &[point.as_ref()])?;
                        }
                        if !row.points.is_empty() {
                            ensure!(
                                row.points.windows(2).all(|p| p[0].ts < p[1].ts)
                                    && row.points.last().unwrap().ts == row.last.ts,
                                "invalid restored chronology"
                            );
                            let refs = row.points.iter().map(Point::as_ref).collect::<Vec<_>>();
                            builder.add(id, &refs)?;
                        }
                    }
                }
                Ok(())
            },
        )?);
        Ok(())
    })?;
    for (name, meta) in &h.metadata {
        dictionary::metadata(&mut bytes, name, meta)?;
    }
    if !bytes.is_empty() {
        dictionary::append(&mut defs, &bytes, indexed)?;
    }
    defs.sync()?;
    m.through = 1;
    m.series = orders.len();
    checkpoint::write_latest(dst, 1, &latest)?;
    if prefix.count > 0 {
        m.boundary = Some(prefix);
    } else {
        fs::remove_file(dst.join(prefix.file))?;
    }
    let raw = raw.unwrap();
    m.count = raw.count;
    if raw.count > 0 {
        m.parts.push(raw);
    } else {
        fs::remove_file(dst.join(raw.file))?;
    }
    for t in &cfg.tiers {
        m.tiers.insert(
            t.name.clone(),
            StoredTier {
                policy: t.clone(),
                windows: Default::default(),
                sources: Default::default(),
                remote: Default::default(),
            },
        );
    }
    let mut part = 0u64;
    loop {
        let frame = if let Some(first) = next.take() {
            first
        } else {
            read_frame(&mut input)?
        };
        match frame {
            Frame::End => break,
            Frame::Window {
                tier,
                end,
                remote,
                columns,
            } => {
                let t = m.tiers.get_mut(&tier).context("unknown local tier")?;
                ensure!(
                    !remote || (replicated && t.policy.storage.remote()),
                    "unexpected remote data"
                );
                let files = t.windows.entry(end).or_default();
                if !columns.is_empty() {
                    part += 1;
                    files.push(segment::generate(
                        dst,
                        format!("tier-restore-{part:x}.zms"),
                        0,
                        |out| {
                            for col in columns {
                                ensure!(
                                    orders.get(col.id as usize) == Some(col.order),
                                    "unknown restored column"
                                );
                                let mut points = Vec::new();
                                codec::decode(&col.data, i64::MIN, i64::MAX, &mut points)?;
                                let refs = points.iter().map(Point::as_ref).collect::<Vec<_>>();
                                out.add(col.id, &refs)?;
                            }
                            Ok(())
                        },
                    )?);
                }
            }
            Frame::Object(r) => {
                r.validate(&h.identity)?;
                let end = r.header.last;
                let t = m
                    .tiers
                    .get_mut(&r.header.tier)
                    .context("unknown object tier")?;
                ensure!(
                    r.header.first == end
                        && r.header.contributions == replicated
                        && r.header.policy == cfg.policy_version
                        && t.policy.storage.remote()
                        && t.windows.insert(end, vec![]).is_none(),
                    "conflicting restored archive"
                );
                m.book
                    .locations
                    .insert((r.header.binding.clone(), r.header.binding_version));
                m.book.generation = m.book.generation.max(r.header.generation);
                m.book.sealed_before = m.book.sealed_before.max(end);
                t.sources.insert(end, r.digest);
                t.remote.insert(end, *r);
            }
            _ => anyhow::bail!("unexpected restore frame"),
        }
    }
    check_end(&mut input)?;
    for t in m.tiers.values_mut().filter(|t| t.policy.storage.remote()) {
        for (&end, files) in &t.windows {
            if !t.remote.contains_key(&end) {
                t.sources
                    .insert(end, super::super::source_hash(dst, files)?);
            }
        }
    }
    m.publish(dst)?;
    if let Some(limit) = cfg.quotas.local_bytes {
        let usage = fs::read_dir(dst)?
            .map(|f| Ok(f?.metadata()?.len()))
            .sum::<std::io::Result<u64>>()?;
        ensure!(usage <= limit, "target disk quota exceeded");
    }
    Ok(Installed {
        orders,
        sealed: m.book.sealed_before,
    })
}
