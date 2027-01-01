//! Independent cluster images. Only the administrative client sees all three logical copies.
use super::{
    Client, Network,
    config::{Deployment, NodeId, Shard, VERSION},
    hash_id,
    manifest::Catalog,
    metadata::Values,
    repair::{PieceTransfer, poll_call},
    snapshot,
    wire::{self, Call, Digest, Id, Reply},
};
use crate::{storage::object::transfer::Piece, tenant::TenantId};
use anyhow::{Context, Result, bail, ensure};
use futures_util::future::join_all;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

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
    match poll_call(c, id, call, end, 20).await? {
        Reply::Error(e) => bail!("{e}"),
        r => Ok(r),
    }
}
async fn broadcast(
    c: &Client,
    nodes: impl IntoIterator<Item = NodeId>,
    call: &Call,
    end: Instant,
    err: &str,
) -> Result<()> {
    for r in join_all(nodes.into_iter().map(|id| request(c, id, call, end))).await {
        ensure!(matches!(r?, Reply::Done), "{err}");
    }
    Ok(())
}
async fn all(c: &Client, d: &Catalog, call: Call, end: Instant) -> Result<()> {
    let nodes = d.route.ring.active.iter().copied();
    broadcast(c, nodes, &call, end, "backup rejected").await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Barrier {
    Hold(Backup),
    Release(Id),
}
async fn ingress(c: &Client, barrier: Barrier, end: Instant) -> Result<()> {
    let cs = &c.cfg().transport.clients;
    let writers = cs
        .iter()
        .filter(|n| n.starts_with("insert-"))
        .map(|id| hash_id(id));
    broadcast(
        c,
        writers,
        &Call::BackupBarrier(barrier),
        end,
        "barrier rejected",
    )
    .await
}

async fn collect(
    c: &Client,
    d: &Catalog,
    stamp: &Backup,
    root: &Path,
    end: Instant,
) -> Result<Manifest> {
    let (id, revision, cfg) = (stamp.id, d.route.revision(), c.cfg());
    ingress(c, Barrier::Hold(stamp.clone()), end).await?;
    let cut_at = super::wall_ms();
    #[cfg(feature = "fault-injection")]
    super::pause_before(
        root.parent().context("no backup dir")?,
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
    let mut descs = BTreeMap::new();
    for &t in d.records.keys() {
        let rows = c.schema(t, super::metadata::Purpose::Snapshot, end).await?;
        descs.insert(t, rows);
    }
    ensure!(stamp.frozen(), "barrier timed out");
    all(c, d, Call::Thaw { id }, end).await?;
    ingress(c, Barrier::Release(id), end).await?;
    let path = root.join("catalog.bin");
    snapshot::atomic(&path, &wire::encode(&(d, descs))?)?;
    let mut manifest = Manifest {
        format: VERSION,
        source: cfg.cluster_id.clone(),
        time_ms: cut_at,
        revision,
        catalog: Piece::inspect(&path)?,
        slots: Vec::new(),
    };
    let rate = (cfg.resources.transfer_mib_per_sec as f64) * (1 << 20) as f64;
    let mut xfer = PieceTransfer::new(c, end, rate, false);
    for slot in 0..d.route.ring.slots {
        let (call, nodes) = (Call::Inventory { id, slot }, d.route.owners(slot));
        let mut parts = BTreeMap::<TenantId, Vec<_>>::new();
        let replies = join_all(nodes.iter().map(|&n| request(c, n, &call, end))).await;
        for (&n, res) in nodes.iter().zip(replies) {
            let Reply::Inventory(items) = res? else {
                bail!("no inventory")
            };
            for (t, p) in items {
                ensure!(d.records.contains_key(&t), "unexpected tenant");
                parts.entry(t).or_default().push((n, p));
            }
        }
        let mut merged = Parts::new();
        for (tenant, sources) in parts {
            let temp = tempfile::TempDir::new_in(root)?;
            let copies = sources.iter().map(|(n, p)| (*n, p));
            let req = |offset, _| Call::BackupData {
                id,
                slot,
                tenant,
                offset,
            };
            let out = part(root, slot, tenant);
            let piece = xfer
                .merge_copies(d, tenant, copies, temp.path(), out, req)
                .await?;
            merged.insert(tenant, piece);
        }
        manifest.slots.push(merged);
    }
    let ok = stamp.valid() && c.current()?.version == d.version;
    ensure!(ok, "capture lease lost");
    Ok(manifest)
}

pub(super) async fn backup(
    c: &Client,
    d: &Catalog,
    dir: &Path,
    end: Instant,
) -> Result<serde_json::Value> {
    ensure!(!dir.try_exists()?, "destination must be new");
    ensure!(d.route.pending.is_none(), "transition in progress");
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
    let (id, result) = (stamp.id, collect(c, d, &stamp, tmp.path(), end).await);
    let close = Instant::now() + Duration::from_secs(4);
    if result.is_err()
        && let Err(e) = ingress(c, Barrier::Release(id), close).await
    {
        tracing::warn!(error = %e, "barrier cleanup failed");
    }
    if let Err(e) = all(c, d, Call::DropCapture { id }, close).await {
        tracing::warn!(error = %e, "drop capture failed");
    }
    let manifest = result?;
    let bytes = serde_json::to_vec_pretty(&manifest)?;
    let digest = snapshot::name(&wire::sha256(&bytes));
    snapshot::atomic(&tmp.path().join("backup.json"), &bytes)?;
    snapshot::sync_dir(tmp.path())?;
    fs::rename(tmp.path(), dir)?;
    snapshot::sync_dir(&parent)?;
    let parts: usize = manifest.slots.iter().map(BTreeMap::len).sum();
    Ok(serde_json::json!({
        "archive": dir, "sha256": digest, "virtual_slots": manifest.slots.len(),
        "tenants": d.records.len(), "parts": parts, "independent": true
    }))
}

fn parent(dir: &Path) -> Result<PathBuf> {
    let p = dir.parent().context("missing parent")?;
    let p = if p.as_os_str().is_empty() {
        Path::new(".")
    } else {
        p
    };
    fs::create_dir_all(p)?;
    Ok(p.to_owned())
}

fn load_verified(
    root: &Path,
    expected: &str,
) -> Result<(Digest, Manifest, Catalog, BTreeMap<TenantId, Values>)> {
    let data = fs::read(root.join("backup.json"))?;
    let digest = wire::sha256(&data);
    ensure!(snapshot::name(&digest) == expected, "manifest mismatch");
    let m: Manifest = serde_json::from_slice(&data)?;
    ensure!(m.format == VERSION, "bad archive format");
    let path = root.join("catalog.bin");
    m.catalog.verify(&path)?;
    let (old, descs): (Catalog, BTreeMap<TenantId, Values>) = wire::decode(&fs::read(path)?)?;
    let ok = m.slots.len() == old.route.ring.slots as usize
        && m.revision == old.route.revision()
        && old.route.pending.is_none()
        && old.records.keys().eq(descs.keys());
    ensure!(ok, "inconsistent catalog");
    for (s, items) in m.slots.iter().enumerate() {
        for (&t, p) in items {
            ensure!(old.records.contains_key(&t), "unbound part");
            p.verify(&part(root, s as u32, t))?;
        }
    }
    Ok((digest, m, old, descs))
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
        let (digest, manifest, old, descriptions) = load_verified(root, expected)?;
        let ok =
            manifest.slots.len() == cfg.shard_count as usize && manifest.source != cfg.cluster_id;
        ensure!(ok, "incompatible target");
        let catalog = Catalog::local(cfg)?;
        let same_keys = old.records.keys().eq(catalog.records.keys());
        ensure!(same_keys, "missing archived tenant");
        for (id, tgt) in &catalog.records {
            let src = &old.records[id];
            let ok = tgt.dictionary == src.dictionary
                && tgt.auth_epoch >= src.auth_epoch
                && tgt.policy_version >= src.policy_version
                && tgt.quota_version >= src.quota_version
                && tgt.tier_since == src.tier_since
                && src.tenant.policy == tgt.tenant.policy
                && tgt.tenant.ha == src.tenant.ha
                && tgt.tenant.state == src.tenant.state;
            ensure!(ok, "incompatible tenant policy");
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
    let (cfg, node) = (&net.cfg, net.cfg.named(name)?);
    let pinned = cfg
        .restore_from
        .as_deref()
        .context("missing restore_from")?;
    let ok = cfg.generation == 1 && expected.is_none_or(|e| e == pinned);
    ensure!(ok, "bad restore config");
    let restore = Restore::open(cfg, archive, pinned)?;
    let dir = &node.data_dir;
    let empty = !dir.try_exists()? || (dir.is_dir() && fs::read_dir(dir)?.next().is_none());
    ensure!(empty, "volume not empty");
    let base = parent(dir)?;
    let tmp = tempfile::Builder::new()
        .prefix(".zm-recover-")
        .tempdir_in(&base)?;
    let active = restore.catalog.route.ring.active.contains(&node.number());
    ensure!(active, "standby target");
    super::volume::restore(&net, tmp.path(), node.number(), &restore)?;
    snapshot::sync_dir(tmp.path())?;
    #[cfg(feature = "fault-injection")]
    crate::storage::crash_at("cluster_restore_before_publish");
    fs::rename(tmp.path(), dir)?;
    snapshot::sync_dir(&base)?;
    Ok(
        serde_json::json!({"restored": name, "volume": dir, "sha256": snapshot::name(&restore.digest)}),
    )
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
        !self.valid() || (!self.ready && !self.frozen())
    }
}

pub(super) fn verify(root: &Path, expected: &str) -> Result<serde_json::Value> {
    let (_, m, d, _) = load_verified(root, expected)?;
    Ok(serde_json::json!({
        "verified": true, "source": m.source, "sha256": expected,
        "slots": m.slots.len(), "tenants": d.records.len()
    }))
}
