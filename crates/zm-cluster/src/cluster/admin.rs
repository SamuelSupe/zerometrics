//! Stateless administration. Local commands never require a live cluster.
use super::{
    Client, Network, Role, archive,
    autoscale::{ReshardCoordinator, ScaleAction, ScaleRequest, parse_inline_node},
    config::{Node, Shard, VERSION, valid_id},
    discovery::{PeerRegistry, now_ms_u64},
    manifest::{self, Catalog, Signed},
    publication, repair,
    ring::Loads,
    snapshot,
    wire::{Call, Id, Reply},
};
use anyhow::{Context, Result, bail, ensure};
use ring::signature::KeyPair;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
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
    ScaleAdd,
    ScaleRemove,
    Rebalance,
    ScaleStatus,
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
    #[arg(long, value_delimiter = ',')]
    pub scale_nodes: Vec<String>,
    #[arg(long)]
    pub nodes_file: Option<PathBuf>,
    #[arg(long, value_delimiter = ',')]
    pub weights: Vec<String>,
    #[arg(long)]
    pub keep_standby: bool,
    #[arg(long)]
    pub dry_run: bool,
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
        (Role::Admin, Op::ScaleAdd | Op::ScaleRemove | Op::Rebalance) => {
            let action = build_scale_action(op, args)?;
            let coordinator = ReshardCoordinator::for_network(&c.net);
            let out_path = if args.dry_run {
                args.output.clone()
            } else {
                Some(req_path(&args.output, "--output")?.to_owned())
            };
            let work_dir = out_path
                .as_deref()
                .and_then(Path::parent)
                .filter(|p| !p.as_os_str().is_empty())
                .map_or_else(std::env::temp_dir, Path::to_owned)
                .join(format!(
                    ".zm-autoscale-{}-{}-{:032x}",
                    std::process::id(),
                    now_ms_u64(),
                    u128::from_le_bytes(Id::new().bytes())
                ));
            let pair = if args.dry_run {
                let rng = ring::rand::SystemRandom::new();
                let pkcs8 = ring::signature::Ed25519KeyPair::generate_pkcs8(&rng)
                    .map_err(|_| anyhow::anyhow!("ephemeral dry-run keygen failed"))?;
                ring::signature::Ed25519KeyPair::from_pkcs8(pkcs8.as_ref())
                    .map_err(|_| anyhow::anyhow!("ephemeral dry-run key failed"))?
            } else {
                let pair = manifest::private(req_path(&args.signing_key, "--signing-key")?)?;
                ensure!(pair.public_key().as_ref() == key, "wrong signing key");
                pair
            };
            let req = ScaleRequest {
                action,
                operation_id: None,
                output_dir: work_dir,
                final_receipt: out_path,
                dry_run: args.dry_run,
                repair_jobs: args.scope.jobs.clamp(1, 64),
                rate_mib: args.scope.rate_mib,
                isolate: args.isolate.clone(),
                require_all: args.require_all,
            };
            let outcome = coordinator.execute_scale(&c, doc, &pair, req, end).await?;
            json!({
                "status": outcome.status,
                "plan": outcome.plan.summary_json(),
                "dry_run": outcome.dry_run,
                "overlap_generation": outcome.overlap_generation,
                "final_generation": outcome.final_generation,
                "retired_generation": outcome.retired_generation,
                "receipt": outcome.receipt_path,
                "caught_up_members": outcome.caught_up_members,
            })
        }
        (Role::Admin, Op::ScaleStatus) => {
            let loads = c.observe(c.deadline().min(end)).await;
            let registry = PeerRegistry::from_deployment(cfg);
            registry.update_from_loads(cfg, &loads, now_ms_u64());
            let poll_report = registry.poll_once(Some(&c.net)).await;
            let autoscale = c.net.autoscale_status().await;
            let discovery = registry.snapshot_json();
            json!({
                "cluster_id": cfg.cluster_id,
                "generation": cfg.generation,
                "virtual_slots": cfg.shard_count,
                "pending_transition": d.route.pending.is_some(),
                "autoscale": autoscale,
                "discovery": discovery,
                "poll_report": poll_report,
            })
        }
        _ => bail!("unsupported operation"),
    };
    println!("{val}");
    Ok(())
}

fn build_scale_action(op: Op, args: &AdminArgs) -> Result<ScaleAction> {
    const MAX_NODES_FILE_BYTES: u64 = 4 * 1024 * 1024;
    match op {
        Op::ScaleAdd => {
            let mut nodes = Vec::new();
            let mut promote_standby = Vec::new();
            let mut seen_ids = BTreeSet::new();
            if let Some(path) = &args.nodes_file {
                let meta =
                    std::fs::metadata(path).with_context(|| format!("stat {}", path.display()))?;
                ensure!(
                    meta.len() <= MAX_NODES_FILE_BYTES,
                    "nodes file {} exceeds {} bytes limit",
                    path.display(),
                    MAX_NODES_FILE_BYTES
                );
                let raw = std::fs::read_to_string(path)
                    .with_context(|| format!("read {}", path.display()))?;
                let parsed: Vec<Node> = if let Ok(list) = serde_yaml_ng::from_str::<Vec<Node>>(&raw)
                {
                    list
                } else {
                    let single: Node = serde_yaml_ng::from_str(&raw).with_context(|| {
                        format!("parse storage node(s) from {}", path.display())
                    })?;
                    vec![single]
                };
                for node in parsed {
                    ensure!(
                        valid_id(&node.id),
                        "invalid storage node id {:?} in {}",
                        node.id,
                        path.display()
                    );
                    ensure!(
                        seen_ids.insert(node.id.clone()),
                        "duplicate storage node id {}",
                        node.id
                    );
                    nodes.push(node);
                }
            }
            for item in args.scale_nodes.iter().chain(args.to.iter()) {
                let trimmed = item.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if trimmed.contains('=') {
                    let node = parse_inline_node(trimmed)?;
                    ensure!(
                        seen_ids.insert(node.id.clone()),
                        "duplicate storage node id {}",
                        node.id
                    );
                    nodes.push(node);
                } else {
                    ensure!(
                        valid_id(trimmed),
                        "invalid standby storage node id {trimmed:?}"
                    );
                    ensure!(
                        seen_ids.insert(trimmed.to_owned()),
                        "duplicate storage node id {trimmed}"
                    );
                    promote_standby.push(trimmed.to_owned());
                }
            }
            ensure!(
                !nodes.is_empty() || !promote_standby.is_empty(),
                "scale-add requires --scale-nodes, --to, or --nodes-file"
            );
            Ok(ScaleAction::Add {
                nodes,
                promote_standby,
            })
        }
        Op::ScaleRemove => {
            let mut node_ids = Vec::new();
            let mut seen = BTreeSet::new();
            for raw in args.scale_nodes.iter().chain(args.to.iter()) {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    continue;
                }
                ensure!(valid_id(trimmed), "invalid storage node id {trimmed:?}");
                ensure!(
                    seen.insert(trimmed.to_owned()),
                    "duplicate remove storage node id {trimmed}"
                );
                node_ids.push(trimmed.to_owned());
            }
            ensure!(
                !node_ids.is_empty(),
                "scale-remove requires --scale-nodes or --to"
            );
            Ok(ScaleAction::Remove {
                node_ids,
                keep_standby: args.keep_standby,
            })
        }
        Op::Rebalance => {
            let mut weights = BTreeMap::new();
            for entry in &args.weights {
                let Some((id, val)) = entry.split_once('=') else {
                    bail!("invalid --weights entry {entry}, expected <node_id>=<weight>");
                };
                let id = id.trim();
                ensure!(valid_id(id), "invalid storage node id {id:?} in --weights");
                let w: u32 = val
                    .trim()
                    .parse()
                    .with_context(|| format!("invalid weight in {entry}"))?;
                ensure!(
                    (1..=10000).contains(&w),
                    "weight {w} out of range (1..=10000) for {id}"
                );
                ensure!(
                    weights.insert(id.to_owned(), w).is_none(),
                    "duplicate --weights entry for {id}"
                );
            }
            Ok(ScaleAction::Rebalance { weights })
        }
        _ => bail!("unexpected scale op {op:?}"),
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(clap::Parser)]
    struct Cli {
        #[arg(long)]
        role: Option<String>,
        #[command(flatten)]
        admin: AdminArgs,
    }

    #[test]
    fn scale_admin_ops_parse_and_build_actions() {
        let add = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "scale-add",
            "--scale-nodes",
            "store-3",
            "--dry-run",
        ])
        .unwrap();
        assert_eq!(add.admin.operation, Some(Op::ScaleAdd));
        assert!(add.admin.dry_run);
        match build_scale_action(Op::ScaleAdd, &add.admin).unwrap() {
            ScaleAction::Add {
                nodes,
                promote_standby,
            } => {
                assert!(nodes.is_empty());
                assert_eq!(promote_standby, vec!["store-3"]);
            }
            other => panic!("unexpected action {other:?}"),
        }

        let rem = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "scale-remove",
            "--scale-nodes",
            "store-3,store-4",
            "--keep-standby",
        ])
        .unwrap();
        assert_eq!(rem.admin.operation, Some(Op::ScaleRemove));
        match build_scale_action(Op::ScaleRemove, &rem.admin).unwrap() {
            ScaleAction::Remove {
                node_ids,
                keep_standby,
            } => {
                assert_eq!(node_ids, vec!["store-3", "store-4"]);
                assert!(keep_standby);
            }
            other => panic!("unexpected action {other:?}"),
        }

        let reb = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "rebalance",
            "--weights",
            "store-0=100,store-1=200",
        ])
        .unwrap();
        assert_eq!(reb.admin.operation, Some(Op::Rebalance));
        match build_scale_action(Op::Rebalance, &reb.admin).unwrap() {
            ScaleAction::Rebalance { weights } => {
                assert_eq!(weights["store-0"], 100);
                assert_eq!(weights["store-1"], 200);
            }
            other => panic!("unexpected action {other:?}"),
        }

        let st = Cli::try_parse_from(["zm", "--role", "zm-admin", "--operation", "scale-status"])
            .unwrap();
        assert_eq!(st.admin.operation, Some(Op::ScaleStatus));
    }

    #[test]
    fn build_scale_action_rejects_malformed_and_duplicate_inputs() {
        // Duplicate remove IDs must fail.
        let dup_rem = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "scale-remove",
            "--scale-nodes",
            "store-3,store-3",
        ])
        .unwrap();
        assert!(build_scale_action(Op::ScaleRemove, &dup_rem.admin).is_err());

        // Control-char / invalid ID must fail.
        let bad_id = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "scale-remove",
            "--scale-nodes",
            "STORE_BAD",
        ])
        .unwrap();
        assert!(build_scale_action(Op::ScaleRemove, &bad_id.admin).is_err());

        // Duplicate --weights key must fail.
        let dup_w = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "rebalance",
            "--weights",
            "store-0=100,store-0=200",
        ])
        .unwrap();
        assert!(build_scale_action(Op::Rebalance, &dup_w.admin).is_err());

        // Zero weight or overflow weight (> 10000) must fail.
        for bad in ["store-0=0", "store-0=10001"] {
            let cli = Cli::try_parse_from([
                "zm",
                "--role",
                "zm-admin",
                "--operation",
                "rebalance",
                "--weights",
                bad,
            ])
            .unwrap();
            assert!(
                build_scale_action(Op::Rebalance, &cli.admin).is_err(),
                "expected weight rejection for {bad}"
            );
        }

        // Duplicate promote standby ID must fail.
        let dup_add = Cli::try_parse_from([
            "zm",
            "--role",
            "zm-admin",
            "--operation",
            "scale-add",
            "--scale-nodes",
            "store-3,store-3",
        ])
        .unwrap();
        assert!(build_scale_action(Op::ScaleAdd, &dup_add.admin).is_err());
    }
}
