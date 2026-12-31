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
#[derive(clap::Args, Debug)]
pub struct AdminArgs {
    #[arg(long, value_enum, requires = "role")]
    pub operation: Option<Op>,
    #[arg(long)]
    pub previous_config: Option<PathBuf>,
    #[arg(long)]
    next_config: Option<PathBuf>,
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
    #[arg(long,default_value="2m",value_parser=humantime::parse_duration)]
    admin_timeout: Duration,
    #[command(flatten)]
    pub scope: repair::Scope,
    /// Exclude failed parent members from this publication, even if reachable.
    #[arg(long, value_delimiter = ',', conflicts_with = "require_all")]
    pub isolate: Vec<String>,
    /// Refuse publication if any member is unavailable.
    #[arg(long)]
    pub require_all: bool,
}

impl Default for AdminArgs {
    fn default() -> Self {
        Self {
            operation: None,
            previous_config: None,
            next_config: None,
            config_public_key: None,
            signing_key: None,
            output: None,
            to: None,
            archive: None,
            digest: None,
            admin_timeout: Duration::from_secs(120),
            scope: repair::Scope::default(),
            isolate: Vec::new(),
            require_all: false,
        }
    }
}

impl AdminArgs {
    fn secret(&self) -> Result<&Path> {
        self.signing_key
            .as_deref()
            .context("--signing-key required")
    }
    fn output(&self) -> Result<&Path> {
        self.output.as_deref().context("--output required")
    }
    fn archive(&self) -> Result<&Path> {
        self.archive.as_deref().context("--archive required")
    }
}
pub(super) fn offline(mode: super::Mode, args: &AdminArgs, path: &Path) -> Result<bool> {
    use super::Mode;
    let Some(op) = args.operation else {
        return Ok(false);
    };
    let value = match (mode, op) {
        (Mode::Admin, Op::HostId) => json!({"host_id":publication::host_id()?}),
        (Mode::Admin, Op::BuildInfo) => {
            json!({"version":env!("CARGO_PKG_VERSION"),"protocol":VERSION,"arch":std::env::consts::ARCH,
            "zerolang":crate::kernel::enabled(),"roles":["zm-insert","zm-select","zm-storage"]})
        }
        (Mode::Admin, Op::Keygen) => {
            let path = args
                .config_public_key
                .as_deref()
                .context("--config-public-key required")?;
            manifest::keygen(args.secret()?, path)?;
            json!({"public_key":path})
        }
        (Mode::Admin, Op::Sign) => {
            let key = manifest::private(args.secret()?)?;
            if let Some(p) = &args.config_public_key {
                ensure!(
                    std::fs::read(p)? == key.public_key().as_ref(),
                    "signing key does not match deployment trust anchor"
                );
            }
            let next = manifest::sign(path, args.previous_config.as_deref(), &key)?;
            let output = args.output()?;
            ensure!(!output.try_exists()?, "choose a new candidate path");
            snapshot::atomic(output, &next.data)?;
            json!({"generation":next.cfg.generation,"configuration_digest":snapshot::name(&next.cfg.digest),
                "active":next.active,"valid_until":next.cfg.valid_until,"path":output})
        }
        (Mode::Backup, Op::Verify) => archive::verify(
            args.archive()?,
            args.digest.as_deref().context("--digest required")?,
        )?,
        _ => return Ok(false),
    };
    println!("{value}");
    Ok(true)
}

pub(super) async fn run(
    role: Role,
    net: Arc<Network>,
    doc: &Signed,
    key: &[u8],
    args: &AdminArgs,
) -> Result<()> {
    let op = args.operation.context("--operation required")?;
    let c = Client::new(net);
    let d = &c.net.catalog;
    let cfg = c.cfg();
    ensure!(doc.active, "an activated configuration is required");
    ensure!(
        args.admin_timeout <= Duration::from_secs(86400) && !args.admin_timeout.is_zero(),
        "invalid admin timeout"
    );
    let end = Instant::now() + args.admin_timeout;
    let value = match (role, op) {
        (Role::Backup, Op::Backup) => archive::backup(&c, d, args.archive()?, end).await?,
        (Role::Backup, Op::Restore) => {
            let name = args
                .to
                .as_deref()
                .context("restore requires --to <storage-id>")?
                .to_owned();
            let target = Network::new(doc.for_node(&name)?, c.net.id.clone())?;
            let path = args.archive()?.to_owned();
            let digest = args.digest.clone();
            tokio::task::spawn_blocking(move || {
                archive::restore(target, &path, &name, digest.as_deref())
            })
            .await??
        }
        (Role::Admin, Op::Plan | Op::Publish | Op::CatchUp) => {
            let next = Signed::load(
                args.next_config
                    .as_deref()
                    .context("--next-config required")?,
                key,
            )?;
            doc.successor(&next)?;
            if op == Op::CatchUp {
                let id = args.to.as_deref().context("--to member required")?;
                publication::catch_up(&c, &next, id, end).await?;
                json!({"generation":next.cfg.generation, "caught_up":id})
            } else if op == Op::Publish {
                let pair = manifest::private(args.secret()?)?;
                ensure!(
                    pair.public_key().as_ref() == key,
                    "wrong deployment signing key"
                );
                publication::publish(&c, doc, &next, &pair, args.output()?, args, end).await?
            } else {
                let route = next.cfg.route()?;
                let target = route.pending.as_ref().map_or(&route.ring, |t| &t.next);
                let moved = (0..cfg.shard_count)
                    .filter(|s| target.owners(*s) != d.route.ring.owners(*s))
                    .count();
                json!({"from":cfg.generation,"to":next.cfg.generation,"moved_slots":moved,"virtual_slots":cfg.shard_count,
                        "rolling":doc.can_roll(&next)?,"w3_single_failure_slots":route.protected_slots(),"dual_write":route.pending.is_some(),"coverage_required":d.route.pending.is_some() && route.pending.is_none()})
            }
        }
        (Role::Admin, Op::Status | Op::Preflight) => {
            let loads = c.observe(c.deadline().min(end)).await;
            let ready = supported(d, &loads);
            if op == Op::Preflight {
                ready.as_ref().map_err(|e| anyhow::anyhow!("{e:#}"))?;
            }
            let storage = cfg
                .storage
                .iter()
                .map(|n| (n.number(), &n.id))
                .collect::<std::collections::BTreeMap<_, _>>();
            json!({"ready":ready.is_ok(),"reason":ready.err().map(|e|e.to_string()),"cluster_id":cfg.cluster_id,
                "completed":doc.completed,"storage":storage,"clients":cfg.transport.clients,"isolated_at_publication":doc.isolated,
                "generation":cfg.generation,"format":VERSION,"write_mode":cfg.write_mode,"read_copies":d.route.ring.reads(cfg.write_mode),
                "write_copies":cfg.write_mode.acks(),"persistence":super::diagnostics::persistence(cfg.write_mode),
                "configuration_digest":snapshot::name(&cfg.digest),"coverage_digest":cfg.coverage_digest,
                "route":d.route,"w3_single_failure_slots":d.route.protected_slots(),"members":loads,"virtual_slots":cfg.shard_count,"valid_until":cfg.valid_until})
        }
        (Role::Admin, Op::Checkpoint) => {
            checkpoint(&c, d, args.scope.shard, end).await?;
            json!({"checkpointed":true})
        }
        (Role::Admin, Op::Repair) => {
            let (report, digest) = repair::once(&c, &args.scope, end).await?;
            let mut value = serde_json::to_value(report)?;
            value["inventory_digest"] = digest.into();
            value
        }
        _ => bail!("unsupported operation for this role"),
    };
    println!("{value}");
    Ok(())
}

fn supported(d: &Catalog, loads: &Loads) -> Result<()> {
    for node in d.route.nodes() {
        let health = loads.get(&node).context("member offline")?;
        ensure!(
            d.volumes.get(&node) == Some(&health.volume)
                && health.revision == d.route.revision()
                && health.format == VERSION
                && health.software.starts_with(concat!(
                    env!("CARGO_PKG_VERSION_MAJOR"),
                    ".",
                    env!("CARGO_PKG_VERSION_MINOR"),
                    "."
                )),
            "incompatible format, version or route"
        );
        ensure!(
            health.slots.values().all(|s| !s.damaged && !s.blocked),
            "slot needs recovery"
        );
    }
    for s in 0..d.route.ring.slots {
        ensure!(
            d.route
                .owners(s)
                .iter()
                .all(|n| loads[n].slots.contains_key(&s)),
            "incomplete data placement"
        );
    }
    Ok(())
}

async fn checkpoint(c: &Client, d: &Catalog, only: Option<Shard>, until: Instant) -> Result<()> {
    let loads = c.observe(until).await;
    let mut targets = vec![];
    for id in d.route.nodes() {
        let n = loads.get(&id).context("storage node unavailable")?;
        let shards = n
            .slots
            .keys()
            .filter(|s| only.is_none_or(|v| v == **s))
            .copied()
            .collect::<Vec<_>>();
        for &s in &shards {
            targets.push((id, s, n.slots[&s].applied));
        }
        ensure!(
            matches!(
                c.net.call(id, &Call::Checkpoint { shards }, until).await?,
                Reply::Done
            ),
            "checkpoint refused"
        );
    }
    ensure!(!targets.is_empty(), "unknown checkpoint slot");
    loop {
        ensure!(Instant::now() < until, "checkpoint deadline");
        let loads = c.observe(until).await;
        if targets.iter().all(|(id, s, want)| {
            loads
                .get(id)
                .and_then(|h| h.slots.get(s))
                .is_some_and(|l| l.checkpoint >= *want)
        }) {
            return Ok(());
        }
        sleep(Duration::from_millis(30)).await;
    }
}
