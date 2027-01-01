//! Stateless administration. Local commands never require a live cluster.
use super::{
    Client, Network, Role, archive,
    config::{Shard, VERSION},
    manifest::{self, Catalog, Signed},
    publication, repair,
    ring::Loads,
    snapshot,
    wire::{Call, Reply},
};
use anyhow::{Context, Result, bail, ensure};
use ring::signature::KeyPair;
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep};

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    HostId,
    Keygen,
    Sign,
    Plan,
    Publish,
    CatchUp,
    Status,
    Checkpoint,
    Repair,
    Preflight,
    BuildInfo,
    Backup,
    Verify,
    Restore,
}
#[derive(clap::Args, Debug, Default)]
pub struct AdminArgs {
    #[arg(long, value_enum, requires = "role")]
    pub operation: Option<Op>,
    #[arg(long)]
    pub previous_config: Option<PathBuf>,
    #[arg(long)]
    pub next_config: Option<PathBuf>,
    #[arg(long)]
    pub config_public_key: Option<PathBuf>,
    #[arg(long)]
    signing_key: Option<PathBuf>,
    #[arg(long)]
    output: Option<PathBuf>,
    #[arg(long)]
    pub to: Option<String>,
    #[arg(long)]
    archive: Option<PathBuf>,
    #[arg(long, requires = "archive")]
    digest: Option<String>,
    #[arg(long, value_parser = humantime::parse_duration)]
    admin_timeout: Option<Duration>,
    #[command(flatten)]
    pub scope: repair::Scope,
    #[arg(long, value_delimiter = ',', conflicts_with = "require_all")]
    pub isolate: Vec<String>,
    #[arg(long)]
    pub require_all: bool,
}
fn req_path<'a>(p: &'a Option<PathBuf>, flag: &str) -> Result<&'a Path> {
    p.as_deref().with_context(|| format!("{flag} required"))
}

pub(super) fn offline(mode: super::Mode, args: &AdminArgs, path: &Path) -> Result<bool> {
    use super::Mode;
    let Some(op) = args.operation else {
        return Ok(false);
    };
    let val = match (mode, op) {
        (Mode::Admin, Op::HostId) => json!({"host_id": publication::host_id()?}),
        (Mode::Admin, Op::BuildInfo) => json!({
            "version": env!("CARGO_PKG_VERSION"), "protocol": VERSION, "arch": std::env::consts::ARCH,
            "zerolang": crate::kernel::enabled(), "roles": ["zm-insert", "zm-select", "zm-storage"]
        }),
        (Mode::Admin, Op::Keygen) => {
            let p = req_path(&args.config_public_key, "--config-public-key")?;
            manifest::keygen(req_path(&args.signing_key, "--signing-key")?, p)?;
            json!({"public_key": p})
        }
        (Mode::Admin, Op::Sign) => {
            let key = manifest::private(req_path(&args.signing_key, "--signing-key")?)?;
            if let Some(p) = &args.config_public_key {
                let same = std::fs::read(p)? == key.public_key().as_ref();
                ensure!(same, "key mismatch");
            }
            let next = manifest::sign(path, args.previous_config.as_deref(), &key)?;
            let out = req_path(&args.output, "--output")?;
            ensure!(!out.try_exists()?, "choose a new candidate path");
            snapshot::atomic(out, &next.data)?;
            json!({
                "generation": next.cfg.generation, "configuration_digest": snapshot::name(&next.cfg.digest),
                "active": next.active, "valid_until": next.cfg.valid_until, "path": out
            })
        }
        (Mode::Backup, Op::Verify) => {
            let dig = args.digest.as_deref().context("--digest required")?;
            archive::verify(req_path(&args.archive, "--archive")?, dig)?
        }
        _ => return Ok(false),
    };
    println!("{val}");
    Ok(true)
}

pub(super) async fn run(
    role: Role,
    net: Arc<Network>,
    doc: &Signed,
    key: &[u8],
    args: &AdminArgs,
) -> Result<()> {
    let (op, c) = (
        args.operation.context("--operation required")?,
        Client::new(net),
    );
    let (d, cfg) = (&c.net.catalog, c.cfg());
    let ttl = args.admin_timeout.unwrap_or(Duration::from_secs(120));
    let ok = doc.active && !ttl.is_zero() && ttl <= Duration::from_secs(86400);
    ensure!(ok, "bad config or timeout");
    let end = Instant::now() + ttl;
    let val = match (role, op) {
        (Role::Backup, Op::Backup) => {
            archive::backup(&c, d, req_path(&args.archive, "--archive")?, end).await?
        }
        (Role::Backup, Op::Restore) => {
            let name = args.to.as_deref().context("--to required")?.to_owned();
            let target = Network::new(doc.for_node(&name)?, c.net.id.clone())?;
            let path = req_path(&args.archive, "--archive")?.to_owned();
            let dig = args.digest.clone();
            tokio::task::spawn_blocking(move || {
                archive::restore(target, &path, &name, dig.as_deref())
            })
            .await??
        }
        (Role::Admin, Op::Plan | Op::Publish | Op::CatchUp) => {
            let next = Signed::load(req_path(&args.next_config, "--next-config")?, key)?;
            doc.successor(&next)?;
            match op {
                Op::CatchUp => {
                    let id = args.to.as_deref().context("--to required")?;
                    publication::catch_up(&c, &next, id, end).await?;
                    json!({"generation": next.cfg.generation, "caught_up": id})
                }
                Op::Publish => {
                    let pair = manifest::private(req_path(&args.signing_key, "--signing-key")?)?;
                    ensure!(pair.public_key().as_ref() == key, "wrong signing key");
                    let out = req_path(&args.output, "--output")?;
                    publication::publish(&c, doc, &next, &pair, out, args, end).await?
                }
                _ => {
                    let route = next.cfg.route()?;
                    let tgt = route.pending.as_ref().map_or(&route.ring, |t| &t.next);
                    let diff = |&s: &Shard| tgt.owners(s) != d.route.ring.owners(s);
                    let moved = (0..cfg.shard_count).filter(diff).count();
                    json!({
                        "from": cfg.generation, "to": next.cfg.generation, "moved_slots": moved,
                        "virtual_slots": cfg.shard_count, "rolling": doc.can_roll(&next)?,
                        "w3_single_failure_slots": route.protected_slots(), "dual_write": route.pending.is_some(),
                        "coverage_required": d.route.pending.is_some() && route.pending.is_none()
                    })
                }
            }
        }
        (Role::Admin, Op::Status | Op::Preflight) => {
            let loads = c.observe(c.deadline().min(end)).await;
            let ready = supported(d, &loads);
            if op == Op::Preflight {
                ready.as_ref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
            }
            let st: std::collections::BTreeMap<_, _> =
                cfg.storage.iter().map(|n| (n.number(), &n.id)).collect();
            json!({
                "ready": ready.is_ok(), "reason": ready.err().map(|e| e.to_string()), "cluster_id": cfg.cluster_id,
                "completed": doc.completed, "storage": st, "clients": cfg.transport.clients,
                "isolated_at_publication": doc.isolated, "generation": cfg.generation, "format": VERSION,
                "write_mode": cfg.write_mode, "read_copies": d.route.ring.reads(cfg.write_mode),
                "write_copies": cfg.write_mode.acks(), "persistence": super::diagnostics::persistence(cfg.write_mode),
                "configuration_digest": snapshot::name(&cfg.digest), "coverage_digest": cfg.coverage_digest,
                "route": d.route, "w3_single_failure_slots": d.route.protected_slots(), "members": loads,
                "virtual_slots": cfg.shard_count, "valid_until": cfg.valid_until
            })
        }
        (Role::Admin, Op::Checkpoint) => {
            checkpoint(&c, d, args.scope.shard, end).await?;
            json!({"checkpointed": true})
        }
        (Role::Admin, Op::Repair) => {
            let (rep, dig) = repair::once(&c, &args.scope, end).await?;
            let mut v = serde_json::to_value(rep)?;
            v["inventory_digest"] = dig.into();
            v
        }
        _ => bail!("unsupported operation"),
    };
    println!("{val}");
    Ok(())
}

fn supported(d: &Catalog, loads: &Loads) -> Result<()> {
    let pfx = concat!(
        env!("CARGO_PKG_VERSION_MAJOR"),
        ".",
        env!("CARGO_PKG_VERSION_MINOR"),
        "."
    );
    for node in d.route.nodes() {
        let h = loads.get(&node).context("member offline")?;
        let ok = d.volumes.get(&node) == Some(&h.volume)
            && h.revision == d.route.revision()
            && h.format == VERSION
            && h.software.starts_with(pfx);
        ensure!(ok, "incompatible format, version or route");
        let clean = h.slots.values().all(|s| !s.damaged && !s.blocked);
        ensure!(clean, "slot needs recovery");
    }
    for s in 0..d.route.ring.slots {
        let ok = d
            .route
            .owners(s)
            .iter()
            .all(|n| loads[n].slots.contains_key(&s));
        ensure!(ok, "incomplete placement");
    }
    Ok(())
}

async fn checkpoint(c: &Client, d: &Catalog, only: Option<Shard>, until: Instant) -> Result<()> {
    let (loads, mut targets) = (c.observe(until).await, vec![]);
    for id in d.route.nodes() {
        let n = loads.get(&id).context("node unavailable")?;
        let it = n.slots.keys().filter(|&&s| only.is_none_or(|v| v == s));
        let shards: Vec<_> = it.copied().collect();
        targets.extend(shards.iter().map(|&s| (id, s, n.slots[&s].applied)));
        let r = c.net.call(id, &Call::Checkpoint { shards }, until).await?;
        ensure!(matches!(r, Reply::Done), "checkpoint refused");
    }
    ensure!(!targets.is_empty(), "unknown checkpoint slot");
    loop {
        ensure!(Instant::now() < until, "checkpoint deadline");
        let loads = c.observe(until).await;
        let done = targets.iter().all(|&(id, s, want)| {
            loads
                .get(&id)
                .and_then(|h| h.slots.get(&s))
                .is_some_and(|l| l.checkpoint >= want)
        });
        if done {
            return Ok(());
        }
        sleep(Duration::from_millis(30)).await;
    }
}
