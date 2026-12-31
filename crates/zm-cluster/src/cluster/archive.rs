//! Independent cluster images. Only the administrative client sees all
//! three logical copies. Storage RPCs never refer to a shared filesystem.
use super::{
    Client, Network,
    config::{Deployment, NodeId, Shard, VERSION},
    manifest::Catalog,
    metadata::Values,
    snapshot::{self, PIECE},
    wire::{self, Call, Digest, Id, Reply},
};
use crate::{
    storage::object::transfer::{self, Piece},
    tenant::TenantId,
};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep};

type Parts = BTreeMap<TenantId, Piece>;
#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    format: u32,
    pub source: String,
    time_ms: i64,
    revision: u64,
    catalog: Piece,
    pub slots: Vec<Parts>,
}

pub(super) fn part(root: &Path, slot: Shard, t: TenantId) -> PathBuf {
    root.join(format!("part-{slot:08x}-{t}.zmt"))
}

async fn request(c: &Client, id: NodeId, call: &Call, end: Instant) -> Result<Reply> {
    loop {
        ensure!(Instant::now() < end, "snapshot deadline");
        match c.net.call(id, call, c.deadline().min(end)).await? {
            Reply::Pending => sleep(Duration::from_millis(20)).await,
            Reply::Error(e) => bail!("{e}"),
            r => return Ok(r),
        }
    }
}
async fn all(c: &Client, d: &Catalog, call: Call, end: Instant) -> Result<()> {
    let responses = join_all(
        d.route
            .ring
            .active
            .iter()
            .map(|&id| request(c, id, &call, end)),
    )
    .await;
    for response in responses {
        ensure!(matches!(response?, Reply::Done), "invalid backup response");
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Barrier {
    Hold(Backup),
    Release(Id),
}
async fn ingress(c: &Client, barrier: Barrier, end: Instant) -> Result<()> {
    let call = &Call::BackupBarrier(barrier);
    let producers = c
        .cfg()
        .transport
        .clients
        .iter()
        .filter(|n| n.starts_with("insert-"));
    let results = join_all(
        producers.map(|id| request(c, xxhash_rust::xxh3::xxh3_64(id.as_bytes()), call, end)),
    )
    .await;
    for response in results {
        ensure!(matches!(response?, Reply::Done), "write barrier rejected");
    }
    Ok(())
}

async fn collect(
    c: &Client,
    d: &Catalog,
    stamp: &Backup,
    root: &Path,
    end: Instant,
) -> Result<Manifest> {
    let id = stamp.id;
    let revision = d.route.revision();
    ingress(c, Barrier::Hold(stamp.clone()), end).await?;
    let cut_at = super::wall_ms();
    #[cfg(feature = "fault-injection")]
    super::pause_before(
        root.parent().context("missing backup directory")?,
        "BACKUP_CUT",
        revision,
    )?;
    all(
        c,
        d,
        Call::Capture {
            stamp: stamp.clone(),
            revision,
        },
        end,
    )
    .await?;
    let mut descriptions = BTreeMap::new();
    for &t in d.records.keys() {
        descriptions.insert(
            t,
            c.schema(t, super::metadata::Purpose::Snapshot, end).await?,
        );
    }
    ensure!(stamp.frozen(), "backup barrier timed out");
    all(c, d, Call::Thaw { id }, end).await?;
    ingress(c, Barrier::Release(id), end).await?;
    let path = root.join("catalog.bin");
    snapshot::atomic(&path, &wire::encode(&(d, descriptions))?)?;
    let mut manifest = Manifest {
        format: VERSION,
        source: c.cfg().cluster_id.clone(),
        time_ms: cut_at,
        revision,
        catalog: Piece::inspect(&path)?,
        slots: Vec::new(),
    };
    let rate = (c.cfg().resources.transfer_mib_per_sec as f64) * (1 << 20) as f64;
    let mut next = Instant::now();
    for slot in 0..d.route.ring.slots {
        let call = Call::Inventory { id, slot };
        let mut parts = BTreeMap::<TenantId, Vec<(NodeId, Piece)>>::new();
        let nodes = d.route.owners(slot);
        let results = join_all(nodes.iter().map(|&n| request(c, n, &call, end))).await;
        for (&n, result) in nodes.iter().zip(results) {
            let Reply::Inventory(items) = result? else {
                bail!("backup inventory unavailable")
            };
            for (tenant, p) in items {
                ensure!(
                    d.records.contains_key(&tenant),
                    "unexpected tenant in backup"
                );
                parts.entry(tenant).or_default().push((n, p));
            }
        }
        let mut merged = Parts::new();
        for (tenant, sources) in parts {
            let temp = tempfile::TempDir::new_in(root)?;
            let mut seen = BTreeSet::new();
            let mut inputs = vec![];
            for (n, p) in sources {
                let path = temp.path().join(snapshot::name(&p.digest));
                if seen.insert(p.digest) {
                    let mut f = File::create_new(&path)?;
                    let mut offset = 0;
                    while offset < p.size {
                        let req = Call::BackupData {
                            id,
                            slot,
                            tenant,
                            offset,
                        };
                        let Reply::Data(block) = request(c, n, &req, end).await? else {
                            bail!("missing backup frame")
                        };
                        ensure!(
                            !block.is_empty()
                                && block.len() <= PIECE
                                && block.len() as u64 <= p.size - offset,
                            "invalid backup extent"
                        );
                        f.write_all(&block)?;
                        offset += block.len() as u64;
                        next = next.max(Instant::now())
                            + Duration::from_secs_f64(block.len() as f64 / rate);
                        ensure!(next < end, "transfer exceeds backup deadline");
                        tokio::time::sleep_until(next).await;
                    }
                    p.verify(&path)?;
                }
                inputs.push(path);
            }
            let tiers = d
                .records
                .get(&tenant)
                .context("unknown backup tenant")?
                .tenant
                .policy
                .tiers
                .clone();
            let dest = part(root, slot, tenant);
            let output =
                tokio::task::spawn_blocking(move || transfer::merge(&inputs, &dest, &tiers))
                    .await??;
            merged.insert(tenant, output);
        }
        manifest.slots.push(merged);
    }
    ensure!(
        stamp.valid() && c.current()?.version == d.version,
        "capture lease lost"
    );
    Ok(manifest)
}

pub(super) async fn backup(
    c: &Client,
    d: &Catalog,
    dir: &Path,
    end: Instant,
) -> Result<serde_json::Value> {
    ensure!(!dir.try_exists()?, "backup destination must be new");
    let parent = parent(dir)?;
    let tmp = tempfile::Builder::new()
        .prefix(".zm-snapshot-")
        .tempdir_in(&parent)?;
    let at = super::wall_ms();
    let ttl = end
        .saturating_duration_since(Instant::now())
        .as_millis()
        .min(86_400_000) as i64;
    let stamp = Backup {
        id: Id::new(),
        at,
        expires: at.saturating_add(ttl),
        ready: false,
    };
    let id = stamp.id;
    ensure!(
        d.route.pending.is_none(),
        "cannot take a backup during a routing transition"
    );
    let result = collect(c, d, &stamp, tmp.path(), end).await;
    let close = Instant::now() + Duration::from_secs(4);
    if result.is_err()
        && let Err(e) = ingress(c, Barrier::Release(id), close).await
    {
        tracing::warn!(error = %e, "failed to release backup write barrier during cleanup");
    }
    if let Err(e) = all(c, d, Call::DropCapture { id }, close).await {
        tracing::warn!(error = %e, "failed to drop backup capture during cleanup");
    }
    let manifest = result?;
    let bytes = serde_json::to_vec_pretty(&manifest)?;
    let digest = snapshot::name(&wire::sha256(&bytes));
    snapshot::atomic(&tmp.path().join("backup.json"), &bytes)?;
    snapshot::sync_dir(tmp.path())?;
    fs::rename(tmp.path(), dir)?;
    snapshot::sync_dir(&parent)?;
    Ok(
        serde_json::json!({"archive":dir,"sha256":digest,"virtual_slots":manifest.slots.len(),
        "tenants":d.records.len(),"parts":manifest.slots.iter().map(|p|p.len()).sum::<usize>(),"independent":true}),
    )
}

fn parent(dir: &Path) -> Result<PathBuf> {
    let parent = dir.parent().context("missing parent path")?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    fs::create_dir_all(parent)?;
    Ok(parent.to_owned())
}
pub(super) struct Restore<'a> {
    pub root: &'a Path,
    pub digest: Digest,
    pub manifest: Manifest,
    pub catalog: Catalog,
    pub descriptions: BTreeMap<TenantId, Values>,
}
impl<'a> Restore<'a> {
    fn open(cfg: &Deployment, root: &'a Path, expected: &str) -> Result<Self> {
        let data = fs::read(root.join("backup.json"))?;
        let digest = wire::sha256(&data);
        ensure!(
            snapshot::name(&digest) == expected,
            "backup manifest digest mismatch"
        );
        let manifest: Manifest = serde_json::from_slice(&data)?;
        ensure!(
            manifest.format == VERSION
                && manifest.slots.len() == cfg.shard_count as usize
                && manifest.source != cfg.cluster_id,
            "restore requires a fresh cluster ID, matching format and virtual_slots"
        );
        let path = root.join("catalog.bin");
        manifest.catalog.verify(&path)?;
        let (old, descriptions): (Catalog, BTreeMap<TenantId, Values>) =
            wire::decode(&fs::read(path)?)?;
        ensure!(
            old.route.revision() == manifest.revision
                && old.route.ring.slots == cfg.shard_count
                && old.route.pending.is_none()
                && old.records.keys().eq(descriptions.keys()),
            "inconsistent backup catalog"
        );
        let catalog = Catalog::local(cfg)?;
        ensure!(
            old.records.keys().eq(catalog.records.keys()),
            "configure every archived tenant on the new cluster"
        );
        for (id, target) in &catalog.records {
            let source = &old.records[id];
            ensure!(
                target.dictionary == source.dictionary
                    && target.auth_epoch >= source.auth_epoch
                    && target.policy_version >= source.policy_version
                    && target.quota_version >= source.quota_version
                    && target.tier_since == source.tier_since
                    && source.tenant.policy == target.tenant.policy
                    && target.tenant.ha == source.tenant.ha
                    && target.tenant.state == source.tenant.state,
                "incompatible restored tenant policy"
            );
        }
        for (s, items) in manifest.slots.iter().enumerate() {
            for (&t, p) in items {
                ensure!(
                    catalog.records.contains_key(&t),
                    "unbound tenant backup part"
                );
                p.verify(&part(root, s as u32, t))?;
            }
        }
        Ok(Self {
            manifest,
            catalog,
            descriptions,
            root,
            digest,
        })
    }
}

pub(super) fn restore(
    net: Arc<Network>,
    archive: &Path,
    name: &str,
    expected: Option<&str>,
) -> Result<serde_json::Value> {
    let cfg = &net.cfg;
    let node = cfg.named(name)?;
    let pinned = cfg
        .restore_from
        .as_deref()
        .context("the signed recovery deployment must pin restore_from")?;
    ensure!(
        cfg.generation == 1 && expected.is_none_or(|expected| expected == pinned),
        "restore requires a fresh deployment and the same pinned digest"
    );
    let restore = Restore::open(cfg, archive, pinned)?;
    let dir = &node.data_dir;
    ensure!(
        !dir.try_exists()? || dir.is_dir() && fs::read_dir(dir)?.next().is_none(),
        "restore requires a new volume"
    );
    let base = parent(dir)?;
    let tmp = tempfile::Builder::new()
        .prefix(".zm-recover-")
        .tempdir_in(&base)?;
    ensure!(
        restore.catalog.route.ring.active.contains(&node.number()),
        "destination is a standby"
    );
    super::volume::restore(&net, tmp.path(), node.number(), &restore)?;
    snapshot::sync_dir(tmp.path())?;
    #[cfg(feature = "fault-injection")]
    crate::storage::crash_at("cluster_restore_before_publish");
    fs::rename(tmp.path(), dir)?;
    snapshot::sync_dir(&base)?;
    Ok(serde_json::json!({"restored":name,"volume":dir,"sha256":snapshot::name(&restore.digest)}))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Backup {
    pub id: Id,
    pub at: i64,
    pub expires: i64,
    pub ready: bool,
}
impl Backup {
    pub fn valid(&self) -> bool {
        super::wall_ms() < self.expires
    }
    pub fn frozen(&self) -> bool {
        !self.ready && super::wall_ms() < self.at.saturating_add(30_000) && self.valid()
    }
    pub fn expired(&self) -> bool {
        !self.valid() || !self.ready && !self.frozen()
    }
}

pub(super) fn verify(root: &Path, expected: &str) -> Result<serde_json::Value> {
    let data = fs::read(root.join("backup.json"))?;
    ensure!(
        snapshot::name(&wire::sha256(&data)) == expected,
        "backup manifest digest mismatch"
    );
    let m: Manifest = serde_json::from_slice(&data)?;
    ensure!(m.format == VERSION, "unsupported archive format");
    let path = root.join("catalog.bin");
    m.catalog.verify(&path)?;
    let (d, meta): (Catalog, BTreeMap<TenantId, Values>) = wire::decode(&fs::read(path)?)?;
    ensure!(
        m.slots.len() == d.route.ring.slots as usize
            && m.revision == d.route.revision()
            && d.route.pending.is_none()
            && d.records.keys().eq(meta.keys()),
        "inconsistent manifest"
    );
    for (s, items) in m.slots.iter().enumerate() {
        for (&t, p) in items {
            ensure!(d.records.contains_key(&t), "unbound tenant");
            p.verify(&part(root, s as u32, t))?;
        }
    }
    Ok(
        serde_json::json!({"verified":true,"source":m.source,"sha256":expected,
       "slots":m.slots.len(),"tenants":d.records.len()}),
    )
}
