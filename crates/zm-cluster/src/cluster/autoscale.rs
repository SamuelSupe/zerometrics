//! Minimal-movement RF3 ring rebalancer and online zero-downtime resharding coordinator.
use super::{
    Client, Network,
    admin::AdminArgs,
    config::{Deployment, Node, NodeId, Shard, host_key, valid_id},
    discovery::{PeerRegistry, now_ms_u64},
    manifest::{self, Signed},
    publication, repair,
    ring::{Range, Ring, Transition, WriteMode, place_nodes},
    snapshot,
    wire::Id,
};
use anyhow::{Context, Result, bail, ensure};
use parking_lot::RwLock;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, sleep};

/// A single slot-replica ownership transfer from `from_node` to `to_node`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SlotTransfer {
    pub slot: Shard,
    pub range_start: Shard,
    pub range_end: Shard,
    pub from_node: NodeId,
    pub to_node: NodeId,
    pub from_node_id: String,
    pub to_node_id: String,
}

/// Deterministic RF3 ring transition plan with exact replica transfers and balance statistics.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RebalancePlan {
    pub from_version: u64,
    pub to_version: u64,
    pub next_ring: Ring,
    pub moves: Vec<SlotTransfer>,
    pub moved_slots: usize,
    pub total_slots: u32,
    pub total_replicas: usize,
    pub added_nodes: Vec<String>,
    pub removed_nodes: Vec<String>,
    pub retained_nodes: Vec<String>,
    pub per_node_before: BTreeMap<NodeId, usize>,
    pub per_node_after: BTreeMap<NodeId, usize>,
}

impl RebalancePlan {
    /// Fraction of all slot replicas that transfer ownership in this plan (`0.0..=1.0`).
    pub fn replica_movement_ratio(&self) -> f64 {
        if self.total_replicas == 0 {
            0.0
        } else {
            self.moves.len() as f64 / self.total_replicas as f64
        }
    }

    pub fn is_noop(&self) -> bool {
        self.moves.is_empty() && self.added_nodes.is_empty() && self.removed_nodes.is_empty()
    }

    pub fn to_transition(&self, id: impl Into<String>) -> Transition {
        Transition {
            id: id.into(),
            next: self.next_ring.clone(),
        }
    }

    /// Set of destination nodes receiving at least one transferred slot replica.
    pub fn target_nodes(&self) -> BTreeSet<NodeId> {
        self.moves.iter().map(|m| m.to_node).collect()
    }

    pub fn summary_json(&self) -> Value {
        json!({
            "from_version": self.from_version,
            "to_version": self.to_version,
            "total_slots": self.total_slots,
            "total_replicas": self.total_replicas,
            "moved_slots": self.moved_slots,
            "total_slot_moves": self.moves.len(),
            "replica_movement_ratio": self.replica_movement_ratio(),
            "added_nodes": self.added_nodes,
            "removed_nodes": self.removed_nodes,
            "retained_nodes": self.retained_nodes,
            "per_node_before": self.per_node_before,
            "per_node_after": self.per_node_after,
            "is_noop": self.is_noop(),
        })
    }
}

/// Computes a deterministic, minimal-movement RF3 ring rebalance plan for `target_nodes`.
///
/// Guarantees:
/// - Every slot has exact RF3 distinct owners across distinct hosts and distinct failure domains
///   (maximizing distinct zones up to 3 whenever available, and enforcing `min_zones`).
/// - Minimal data movement via weighted rendezvous hashing: scaling N -> N+1 transfers only
///   ~1/(N+1) of slot replicas, and scale-down only evacuates slots from removed nodes without
///   shuffling surviving owners.
/// - Rejects unsafe scale-down below RF3 (fewer than 3 active storage nodes) or below `min_zones`.
pub fn plan_rebalance(
    current: &Ring,
    target_nodes: &[Node],
    min_zones: usize,
) -> Result<RebalancePlan> {
    let mode = if current.ranges.iter().any(|r| !r.spares.is_empty()) {
        WriteMode::All
    } else {
        WriteMode::Quorum
    };
    plan_rebalance_with_mode(current, target_nodes, min_zones, mode)
}

/// Like [`plan_rebalance`], with explicit [`WriteMode`] control for W3 spare handoffs.
pub fn plan_rebalance_with_mode(
    current: &Ring,
    target_nodes: &[Node],
    min_zones: usize,
    write_mode: WriteMode,
) -> Result<RebalancePlan> {
    plan_rebalance_inner(current, target_nodes, None, min_zones, write_mode)
}

/// Plans an online scale-out adding `add_nodes` to `current_nodes`.
pub fn plan_scale_add(
    current: &Ring,
    current_nodes: &[Node],
    add_nodes: &[Node],
    min_zones: usize,
) -> Result<RebalancePlan> {
    ensure!(
        !add_nodes.is_empty(),
        "scale_add requires at least one node"
    );
    let mut combined = current_nodes.to_vec();
    let mut existing_ids: BTreeSet<String> = combined.iter().map(|n| n.id.clone()).collect();
    for node in add_nodes {
        ensure!(
            existing_ids.insert(node.id.clone()),
            "duplicate storage node id {}",
            node.id
        );
        let mut active = node.clone();
        active.standby = false;
        combined.push(active);
    }
    let names = node_name_map(current_nodes.iter().chain(add_nodes.iter()));
    let mode = if current.ranges.iter().any(|r| !r.spares.is_empty()) {
        WriteMode::All
    } else {
        WriteMode::Quorum
    };
    plan_rebalance_inner(current, &combined, Some(&names), min_zones, mode)
}

/// Plans an online scale-in draining and removing `remove_ids` from `current_nodes`.
pub fn plan_scale_remove(
    current: &Ring,
    current_nodes: &[Node],
    remove_ids: &[String],
    min_zones: usize,
) -> Result<RebalancePlan> {
    ensure!(
        !remove_ids.is_empty(),
        "scale_remove requires at least one node id"
    );
    let drop_set: BTreeSet<&str> = remove_ids.iter().map(String::as_str).collect();
    for id in &drop_set {
        ensure!(
            current_nodes.iter().any(|n| n.id == *id),
            "unknown storage node {id}"
        );
    }
    let remaining: Vec<Node> = current_nodes
        .iter()
        .filter(|n| !drop_set.contains(n.id.as_str()))
        .cloned()
        .collect();
    let names = node_name_map(current_nodes.iter());
    let mode = if current.ranges.iter().any(|r| !r.spares.is_empty()) {
        WriteMode::All
    } else {
        WriteMode::Quorum
    };
    plan_rebalance_inner(current, &remaining, Some(&names), min_zones, mode)
}

fn node_name_map<'a>(nodes: impl Iterator<Item = &'a Node>) -> BTreeMap<NodeId, String> {
    nodes.map(|n| (n.number(), n.id.clone())).collect()
}

fn plan_rebalance_inner(
    current: &Ring,
    target_nodes: &[Node],
    known_names: Option<&BTreeMap<NodeId, String>>,
    min_zones: usize,
    write_mode: WriteMode,
) -> Result<RebalancePlan> {
    ensure!(
        current.slots > 0 && !current.ranges.is_empty(),
        "current ring must have at least one range"
    );
    let mut active_nodes: Vec<&Node> = target_nodes.iter().filter(|n| !n.standby).collect();
    active_nodes.sort_by(|a, b| a.id.cmp(&b.id));
    ensure!(
        active_nodes.len() >= 3,
        "cannot scale below RF3: need at least 3 active storage nodes, got {}",
        active_nodes.len()
    );

    let mut weights = BTreeMap::new();
    let mut active_ids = BTreeSet::new();
    let mut id_to_name: BTreeMap<NodeId, String> = known_names.cloned().unwrap_or_default();
    let mut distinct_zones = BTreeSet::new();
    let mut distinct_hosts = BTreeSet::new();

    for node in &active_nodes {
        ensure!(
            valid_id(&node.id) && node.number() != 0,
            "invalid storage node id {}",
            node.id
        );
        ensure!(
            (1..=10000).contains(&node.weight),
            "invalid weight {} for node {}",
            node.weight,
            node.id
        );
        ensure!(!node.zone.is_empty(), "empty zone for node {}", node.id);
        let host = host_key(&node.rpc);
        ensure!(
            !host.is_empty(),
            "invalid rpc address {} for node {}",
            node.rpc,
            node.id
        );
        ensure!(
            active_ids.insert(node.number()),
            "duplicate node id {}",
            node.id
        );
        weights.insert(node.id.clone(), node.weight);
        id_to_name.insert(node.number(), node.id.clone());
        distinct_zones.insert(node.zone.as_str());
        distinct_hosts.insert(host);
    }

    ensure!(
        distinct_hosts.len() >= 3,
        "RF3 requires at least 3 distinct hosts (got {})",
        distinct_hosts.len()
    );
    ensure!(
        distinct_zones.len() >= min_zones,
        "unsafe scale violating min_zones={min_zones}: only {} distinct zones remain",
        distinct_zones.len()
    );

    let mut next_ranges = Vec::with_capacity(current.ranges.len());
    let mut moves = Vec::new();
    let mut moved_slots = 0usize;

    let name_of = |num: NodeId| -> String {
        id_to_name
            .get(&num)
            .cloned()
            .unwrap_or_else(|| format!("{num:016x}"))
    };

    for range in &current.ranges {
        let (owners, spares) =
            place_nodes(&active_nodes, &weights, range.start, min_zones, write_mode)?;
        let old_set: BTreeSet<NodeId> = range.owners.iter().copied().collect();
        let new_set: BTreeSet<NodeId> = owners.iter().copied().collect();
        if old_set != new_set {
            let width = range.end.saturating_sub(range.start) as usize;
            moved_slots += width;
            let removed: Vec<NodeId> = range
                .owners
                .iter()
                .copied()
                .filter(|n| !new_set.contains(n))
                .collect();
            let added: Vec<NodeId> = owners
                .iter()
                .copied()
                .filter(|n| !old_set.contains(n))
                .collect();
            for (idx, &to_node) in added.iter().enumerate() {
                let from_node = removed
                    .get(idx)
                    .or_else(|| range.owners.first())
                    .copied()
                    .unwrap_or(0);
                let from_node_id = name_of(from_node);
                let to_node_id = name_of(to_node);
                for slot in range.start..range.end {
                    moves.push(SlotTransfer {
                        slot,
                        range_start: range.start,
                        range_end: range.end,
                        from_node,
                        to_node,
                        from_node_id: from_node_id.clone(),
                        to_node_id: to_node_id.clone(),
                    });
                }
            }
        }
        next_ranges.push(Range {
            start: range.start,
            end: range.end,
            owners,
            spares,
        });
    }

    let next_ring = Ring {
        version: current.version.saturating_add(1),
        slots: current.slots,
        ranges: next_ranges,
        active: active_ids.clone(),
    };

    let added_nodes: Vec<String> = active_ids
        .difference(&current.active)
        .map(|&n| name_of(n))
        .collect();
    let removed_nodes: Vec<String> = current
        .active
        .difference(&active_ids)
        .map(|&n| name_of(n))
        .collect();
    let retained_nodes: Vec<String> = current
        .active
        .intersection(&active_ids)
        .map(|&n| name_of(n))
        .collect();

    Ok(RebalancePlan {
        from_version: current.version,
        to_version: next_ring.version,
        per_node_before: current.replica_counts(),
        per_node_after: next_ring.replica_counts(),
        next_ring,
        moves,
        moved_slots,
        total_slots: current.slots,
        total_replicas: (current.slots as usize).saturating_mul(3),
        added_nodes,
        removed_nodes,
        retained_nodes,
    })
}

/// Lifecycle phase of an automated online scaling / resharding operation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReshardPhase {
    #[default]
    Idle,
    Planning,
    StagingOverlap,
    Migrating,
    Verifying,
    CuttingOver,
    CleaningUp,
    Completed,
    Failed,
}

/// Live progress and generation telemetry for cluster resharding, exposed in `/api/v1/status/cluster`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ReshardStatus {
    pub phase: ReshardPhase,
    pub operation_id: Option<String>,
    pub started_ms: u64,
    pub updated_ms: u64,
    pub total_slot_moves: usize,
    pub completed_slot_moves: usize,
    pub bytes_migrated: u64,
    pub last_error: Option<String>,
    pub from_generation: u64,
    pub to_generation: u64,
}

impl ReshardStatus {
    pub fn idle(generation: u64) -> Self {
        Self {
            phase: ReshardPhase::Idle,
            operation_id: None,
            started_ms: 0,
            updated_ms: 0,
            total_slot_moves: 0,
            completed_slot_moves: 0,
            bytes_migrated: 0,
            last_error: None,
            from_generation: generation,
            to_generation: generation,
        }
    }
}

/// Thread-safe live state holder for [`ReshardStatus`] attached to nodes and coordinators.
pub struct ReshardTracker {
    state: RwLock<(ReshardStatus, bool)>,
}

impl ReshardTracker {
    pub fn new(generation: u64) -> Self {
        Self {
            state: RwLock::new((ReshardStatus::idle(generation), false)),
        }
    }

    pub fn from_deployment(cfg: &Deployment) -> Self {
        let tracker = Self::new(cfg.generation);
        tracker.observe_deployment(cfg);
        tracker
    }

    pub fn snapshot(&self) -> ReshardStatus {
        self.state.read().0.clone()
    }

    pub fn update(&self, f: impl FnOnce(&mut ReshardStatus)) {
        let mut guard = self.state.write();
        f(&mut guard.0);
    }

    fn set_coordinator_owned(&self, owned: bool) {
        self.state.write().1 = owned;
    }

    /// Synchronizes passive node tracker state when a new deployment generation rolls locally.
    pub fn observe_deployment(&self, cfg: &Deployment) {
        let Ok(route) = cfg.route() else {
            return;
        };
        let mut guard = self.state.write();
        if guard.1 {
            return;
        }
        let status = &mut guard.0;
        let now = now_ms_u64();
        if let Some(pending) = &route.pending {
            let mut total_moves = 0usize;
            for (old, new) in route.ring.ranges.iter().zip(pending.next.ranges.iter()) {
                let width = old.end.saturating_sub(old.start) as usize;
                let added = new
                    .owners
                    .iter()
                    .filter(|n| !old.owners.contains(n))
                    .count();
                total_moves += added * width;
            }
            status.phase = ReshardPhase::StagingOverlap;
            status.operation_id = Some(pending.id.clone());
            if status.started_ms == 0 {
                status.started_ms = now;
            }
            status.updated_ms = now;
            status.total_slot_moves = total_moves;
            status.completed_slot_moves = 0;
            status.from_generation = cfg.generation.saturating_sub(1).max(1);
            status.to_generation = cfg.generation.saturating_add(1);
            status.last_error = None;
        } else if status.phase == ReshardPhase::StagingOverlap {
            status.phase = ReshardPhase::Completed;
            status.completed_slot_moves = status.total_slot_moves;
            status.updated_ms = now;
            status.to_generation = cfg.generation;
        } else if status.phase == ReshardPhase::Idle {
            status.from_generation = cfg.generation;
            status.to_generation = cfg.generation;
        } else if status.phase == ReshardPhase::Completed {
            status.to_generation = cfg.generation;
            status.updated_ms = now;
        }
    }

    pub fn status_json(&self, cfg: &Deployment) -> Value {
        status_json_with_ring(&self.snapshot(), cfg)
    }
}

pub(crate) fn status_for_deployment(cfg: &Deployment) -> Value {
    let tracker = ReshardTracker::from_deployment(cfg);
    tracker.status_json(cfg)
}

fn status_json_with_ring(status: &ReshardStatus, cfg: &Deployment) -> Value {
    let mut active_storage = 0usize;
    let mut standby_storage = 0usize;
    let mut id_by_num = BTreeMap::new();
    for node in &cfg.storage {
        id_by_num.insert(node.number(), node.id.as_str());
        if node.standby {
            standby_storage += 1;
        } else {
            active_storage += 1;
        }
    }
    let (pending_transition, slot_distribution, skew_ratio) = match cfg.route() {
        Ok(route) => {
            let counts = route.ring.replica_counts();
            let dist: BTreeMap<String, usize> = counts
                .iter()
                .map(|(&num, &c)| {
                    let name = id_by_num
                        .get(&num)
                        .map(|s| (*s).to_owned())
                        .unwrap_or_else(|| format!("{num:016x}"));
                    (name, c)
                })
                .collect();
            let min_c = counts.values().copied().min().unwrap_or(0);
            let max_c = counts.values().copied().max().unwrap_or(0);
            let skew = if min_c == 0 {
                if max_c == 0 { 1.0 } else { f64::INFINITY }
            } else {
                max_c as f64 / min_c as f64
            };
            (route.pending.is_some(), dist, skew)
        }
        Err(_) => (false, BTreeMap::new(), 1.0),
    };
    json!({
        "phase": status.phase,
        "operation_id": status.operation_id,
        "started_ms": status.started_ms,
        "updated_ms": status.updated_ms,
        "total_slot_moves": status.total_slot_moves,
        "completed_slot_moves": status.completed_slot_moves,
        "bytes_migrated": status.bytes_migrated,
        "last_error": status.last_error,
        "from_generation": status.from_generation,
        "to_generation": status.to_generation,
        "ring": {
            "generation": cfg.generation,
            "virtual_slots": cfg.shard_count,
            "active_storage": active_storage,
            "standby_storage": standby_storage,
            "pending_transition": pending_transition,
            "slot_distribution": slot_distribution,
            "skew_ratio": if skew_ratio.is_finite() { json!(skew_ratio) } else { Value::Null },
        }
    })
}

/// Requested cluster scaling or rebalancing mutation.
#[derive(Clone, Debug)]
pub enum ScaleAction {
    /// Add brand-new storage node definitions and/or promote existing standby nodes to active.
    Add {
        nodes: Vec<Node>,
        promote_standby: Vec<String>,
    },
    /// Drain and evacuate all slots from `node_ids`, optionally retiring them from the manifest.
    Remove {
        node_ids: Vec<String>,
        keep_standby: bool,
    },
    /// Rebalance slot ownership across active storage nodes (explicit weights or equalized to 100).
    Rebalance { weights: BTreeMap<String, u32> },
}

/// Parameters controlling an automated online [`ReshardCoordinator::execute_scale`] run.
#[derive(Clone, Debug)]
pub struct ScaleRequest {
    pub action: ScaleAction,
    pub operation_id: Option<String>,
    pub output_dir: PathBuf,
    pub final_receipt: Option<PathBuf>,
    pub dry_run: bool,
    pub repair_jobs: u32,
    pub rate_mib: Option<u64>,
    pub isolate: Vec<String>,
    pub require_all: bool,
}

impl ScaleRequest {
    pub fn new(action: ScaleAction, output_dir: PathBuf) -> Self {
        Self {
            action,
            operation_id: None,
            output_dir,
            final_receipt: None,
            dry_run: false,
            repair_jobs: 2,
            rate_mib: None,
            isolate: Vec::new(),
            require_all: false,
        }
    }
}

/// Outcome returned by [`ReshardCoordinator::execute_scale`].
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScaleOutcome {
    pub status: ReshardStatus,
    pub plan: RebalancePlan,
    pub dry_run: bool,
    pub overlap_generation: Option<u64>,
    pub final_generation: u64,
    pub retired_generation: Option<u64>,
    pub receipt_path: Option<PathBuf>,
    pub caught_up_members: Vec<String>,
}

/// Orchestrates zero-downtime online scale-out, scale-in, and slot rebalancing end-to-end.
pub struct ReshardCoordinator {
    tracker: Arc<ReshardTracker>,
    peers: Arc<PeerRegistry>,
}

impl ReshardCoordinator {
    pub fn new(tracker: Arc<ReshardTracker>, peers: Arc<PeerRegistry>) -> Self {
        Self { tracker, peers }
    }

    pub fn from_deployment(cfg: &Deployment) -> Self {
        Self {
            tracker: Arc::new(ReshardTracker::from_deployment(cfg)),
            peers: Arc::new(PeerRegistry::from_deployment(cfg)),
        }
    }

    pub fn for_network(net: &Network) -> Self {
        if let Some(local) = net.publication.get() {
            Self {
                tracker: local.reshard_tracker(),
                peers: local.peer_registry(),
            }
        } else {
            Self::from_deployment(&net.cfg)
        }
    }

    pub fn status(&self) -> ReshardStatus {
        self.tracker.snapshot()
    }

    pub fn status_json(&self, cfg: &Deployment) -> Value {
        self.tracker.status_json(cfg)
    }

    pub fn tracker(&self) -> &Arc<ReshardTracker> {
        &self.tracker
    }

    pub fn peers(&self) -> &Arc<PeerRegistry> {
        &self.peers
    }

    /// Catches up an isolated or newly-converging member to an endorsed receipt via
    /// [`publication::catch_up`], updating its live heartbeat in [`PeerRegistry`].
    pub(super) async fn catch_up_member(
        &self,
        client: &Client,
        receipt: &Signed,
        member_id: &str,
        end: Instant,
    ) -> Result<()> {
        publication::catch_up(client, receipt, member_id, end).await?;
        let now = now_ms_u64();
        self.peers.sync_deployment(&receipt.cfg, now);
        self.peers.heartbeat(member_id, now);
        Ok(())
    }

    /// Executes an online, zero-downtime cluster scaling / rebalancing workflow:
    /// 1. Plans exact minimal-movement RF3 slot transfers via [`plan_rebalance`].
    /// 2. Builds and auto-signs overlap generation (`G + 1`) with `Transition { id, next }`.
    /// 3. Publishes overlap generation via [`publication::publish`] (dual-write, zero disruption).
    /// 4. Migrates historical slot data online for newly assigned owners (plus [`publication::catch_up`]
    ///    for isolated peers), continuously updating live [`ReshardStatus`].
    /// 5. Verifies replica health, auto-signs and publishes finalized generation (`G + 2`) clearing
    ///    `pending`, and (for `ScaleAction::Remove { keep_standby: false }`) waits for slot
    ///    reclamation and publishes clean retirement (`G + 3`).
    pub(super) async fn execute_scale(
        &self,
        client: &Client,
        parent: &Signed,
        key: &Ed25519KeyPair,
        req: ScaleRequest,
        end: Instant,
    ) -> Result<ScaleOutcome> {
        self.tracker.set_coordinator_owned(true);
        let res = self
            .execute_scale_inner(client, parent, key, req, end)
            .await;
        if let Err(ref e) = res {
            let now = now_ms_u64();
            self.tracker.update(|s| {
                s.phase = ReshardPhase::Failed;
                s.updated_ms = now;
                s.last_error = Some(format!("{e:#}"));
            });
        }
        self.tracker.set_coordinator_owned(false);
        res
    }

    async fn execute_scale_inner(
        &self,
        client: &Client,
        parent: &Signed,
        key: &Ed25519KeyPair,
        req: ScaleRequest,
        end: Instant,
    ) -> Result<ScaleOutcome> {
        ensure!(
            parent.active && parent.completed,
            "parent deployment must be active and completed"
        );
        let current_route = parent.cfg.route()?;
        ensure!(
            current_route.pending.is_none(),
            "cannot start autoscale while a ring transition is already pending"
        );
        if !req.dry_run {
            Signed::verify(parent.data.clone(), key.public_key().as_ref())
                .context("signing key does not match cluster public key")?;
        }

        let started = now_ms_u64();
        let op_id = req
            .operation_id
            .clone()
            .unwrap_or_else(|| format!("reshard-g{}-{started}", parent.cfg.generation));

        self.tracker.update(|s| {
            s.phase = ReshardPhase::Planning;
            s.operation_id = Some(op_id.clone());
            s.started_ms = started;
            s.updated_ms = started;
            s.total_slot_moves = 0;
            s.completed_slot_moves = 0;
            s.bytes_migrated = 0;
            s.last_error = None;
            s.from_generation = parent.cfg.generation;
            s.to_generation = parent.cfg.generation;
        });

        let target = compute_target_nodes(&parent.cfg.storage, &req.action)?;
        let (target_nodes, added_nodes, remove_ids, keep_standby) = (
            target.nodes,
            target.added,
            target.remove_ids,
            target.keep_standby,
        );

        let all_names = node_name_map(parent.cfg.storage.iter().chain(target_nodes.iter()));
        let plan = plan_rebalance_inner(
            &current_route.ring,
            &target_nodes,
            Some(&all_names),
            parent.cfg.placement.distinct_zones,
            parent.cfg.write_mode,
        )?;

        let has_retirement = !remove_ids.is_empty() && !keep_standby;
        let expected_final_gen = if plan.is_noop() {
            if has_retirement {
                parent.cfg.generation + 1
            } else {
                parent.cfg.generation
            }
        } else {
            parent.cfg.generation + 2 + u64::from(has_retirement)
        };

        self.tracker.update(|s| {
            s.total_slot_moves = plan.moves.len();
            s.to_generation = expected_final_gen;
            s.updated_ms = now_ms_u64();
        });

        if req.dry_run {
            let snap = self.tracker.snapshot();
            self.tracker.update(|s| {
                *s = ReshardStatus::idle(parent.cfg.generation);
            });
            return Ok(ScaleOutcome {
                status: snap,
                plan,
                dry_run: true,
                overlap_generation: None,
                final_generation: expected_final_gen,
                retired_generation: None,
                receipt_path: None,
                caught_up_members: Vec::new(),
            });
        }

        if plan.is_noop() && !has_retirement {
            let now = now_ms_u64();
            self.tracker.update(|s| {
                s.phase = ReshardPhase::Completed;
                s.completed_slot_moves = 0;
                s.updated_ms = now;
                s.to_generation = parent.cfg.generation;
            });
            return Ok(ScaleOutcome {
                status: self.tracker.snapshot(),
                plan,
                dry_run: false,
                overlap_generation: None,
                final_generation: parent.cfg.generation,
                retired_generation: None,
                receipt_path: None,
                caught_up_members: Vec::new(),
            });
        }

        fs::create_dir_all(&req.output_dir)?;
        let jobs = req.repair_jobs.clamp(1, 64);
        let mut pub_args = AdminArgs::default();
        pub_args.isolate.clone_from(&req.isolate);
        pub_args.require_all = req.require_all;
        pub_args.scope.jobs = jobs;
        pub_args.scope.rate_mib = req.rate_mib;

        // Update PeerRegistry with draining/joining transitions before staging.
        for id in &remove_ids {
            self.peers.mark_draining(id, now_ms_u64());
        }
        for node in &added_nodes {
            self.peers.register_seed(
                node.id.clone(),
                super::discovery::PeerRole::Storage,
                node.rpc.clone(),
                None,
                node.zone.clone(),
                now_ms_u64(),
            );
        }

        let mut caught_up_members = Vec::new();
        let mut current_doc = parent.clone();
        let mut current_client_owner: Option<Arc<Client>> = None;
        let mut overlap_generation = None;

        if !plan.is_noop() {
            // Phase 1: Stage & publish overlap generation (G + 1) with dual-write Transition.
            self.tracker.update(|s| {
                s.phase = ReshardPhase::StagingOverlap;
                s.updated_ms = now_ms_u64();
            });

            let previous_weights: BTreeMap<String, u32> = parent
                .cfg
                .storage
                .iter()
                .filter(|n| !n.standby)
                .map(|n| (n.id.clone(), n.weight))
                .collect();

            let overlap_cand = build_and_sign_candidate(
                parent,
                &target_nodes,
                Some(&previous_weights),
                key,
                &req.output_dir,
                &format!("{op_id}-overlap"),
            )?;

            // Sanity-check that the signed overlap candidate matches our deterministic plan.
            let overlap_route = overlap_cand.cfg.route()?;
            let staged_next = overlap_route
                .pending
                .as_ref()
                .context("overlap candidate missing pending transition")?;
            ensure!(
                staged_next.next.ranges == plan.next_ring.ranges
                    && staged_next.next.active == plan.next_ring.active,
                "signed overlap ring diverged from rebalance plan"
            );

            let overlap_receipt_path = req
                .output_dir
                .join(format!("{op_id}-gen{}.yaml", overlap_cand.cfg.generation));
            publication::publish(
                client,
                parent,
                &overlap_cand,
                key,
                &overlap_receipt_path,
                &pub_args,
                end,
            )
            .await
            .context("publish overlap generation")?;

            let overlap_receipt = Signed::load(&overlap_receipt_path, key.public_key().as_ref())?;
            overlap_generation = Some(overlap_receipt.cfg.generation);
            self.peers
                .sync_deployment(&overlap_receipt.cfg, now_ms_u64());

            // Catch up any isolated peers on the overlap generation if reachable.
            for iso_id in &overlap_receipt.isolated {
                if self
                    .catch_up_member(client, &overlap_receipt, iso_id, end)
                    .await
                    .is_ok()
                {
                    caught_up_members.push(iso_id.clone());
                }
            }

            // Phase 2: Online historical data migration across all moved slots.
            self.tracker.update(|s| {
                s.phase = ReshardPhase::Migrating;
                s.updated_ms = now_ms_u64();
            });

            let overlap_net = Network::new(
                overlap_receipt.for_node(&client.net.id)?,
                client.net.id.clone(),
            )?;
            let overlap_client = Client::new(overlap_net);
            let isolated_ids: BTreeSet<NodeId> = overlap_receipt
                .isolated
                .iter()
                .filter(|id| !caught_up_members.contains(*id))
                .filter_map(|id| overlap_receipt.cfg.named(id).ok().map(Node::number))
                .collect();

            let batches = slot_migration_batches(&plan.moves);
            for (run_start, run_end, transfer_count) in batches {
                let (shard, from_slot, to_slot, batch_jobs) = if run_end == run_start + 1 {
                    (Some(run_start), None, None, 1)
                } else {
                    (None, Some(run_start), Some(run_end), jobs)
                };
                let scope = repair::Scope {
                    shard,
                    from_slot,
                    to_slot,
                    jobs: batch_jobs,
                    rate_mib: req.rate_mib,
                    promote: true,
                    isolated: isolated_ids.clone(),
                    ..Default::default()
                };
                let (rep, _dig) = repair::once(&overlap_client, &scope, end)
                    .await
                    .with_context(|| format!("migrate slots {run_start}..{run_end}"))?;
                let moved_bytes = rep.downloaded.saturating_add(rep.uploaded);
                self.tracker.update(|s| {
                    s.completed_slot_moves = s
                        .completed_slot_moves
                        .saturating_add(transfer_count)
                        .min(s.total_slot_moves);
                    s.bytes_migrated = s.bytes_migrated.saturating_add(moved_bytes);
                    s.updated_ms = now_ms_u64();
                });
            }

            // Phase 3: Verify migrated target replicas are healthy before cutover.
            self.tracker.update(|s| {
                s.phase = ReshardPhase::Verifying;
                s.updated_ms = now_ms_u64();
            });
            let loads = overlap_client
                .observe(overlap_client.deadline().min(end))
                .await;
            self.peers
                .update_from_loads(&overlap_receipt.cfg, &loads, now_ms_u64());
            for &target_num in &plan.next_ring.active {
                if isolated_ids.contains(&target_num) {
                    continue;
                }
                let health = loads.get(&target_num).with_context(|| {
                    format!("target node {target_num:016x} offline before cutover")
                })?;
                ensure!(
                    health.slots.values().all(|st| !st.damaged),
                    "target node {target_num:016x} has damaged slots before cutover"
                );
            }

            // Phase 4: Build & publish finalized active generation (G + 2), clearing pending.
            self.tracker.update(|s| {
                s.phase = ReshardPhase::CuttingOver;
                s.updated_ms = now_ms_u64();
            });
            let cutover_cand = build_and_sign_candidate(
                &overlap_receipt,
                &target_nodes,
                None,
                key,
                &req.output_dir,
                &format!("{op_id}-cutover"),
            )?;
            let cutover_receipt_path = req
                .output_dir
                .join(format!("{op_id}-gen{}.yaml", cutover_cand.cfg.generation));
            publication::publish(
                &overlap_client,
                &overlap_receipt,
                &cutover_cand,
                key,
                &cutover_receipt_path,
                &pub_args,
                end,
            )
            .await
            .context("publish cutover generation")?;

            let cutover_receipt = Signed::load(&cutover_receipt_path, key.public_key().as_ref())?;
            self.peers
                .sync_deployment(&cutover_receipt.cfg, now_ms_u64());
            for iso_id in &cutover_receipt.isolated {
                if self
                    .catch_up_member(&overlap_client, &cutover_receipt, iso_id, end)
                    .await
                    .is_ok()
                    && !caught_up_members.contains(iso_id)
                {
                    caught_up_members.push(iso_id.clone());
                }
            }

            current_doc = cutover_receipt;
            let cutover_net =
                Network::new(current_doc.for_node(&client.net.id)?, client.net.id.clone())?;
            current_client_owner = Some(Client::new(cutover_net));
        }

        // Phase 5: Cleanup (wait for drained slot reclamation and optionally retire removed nodes).
        self.tracker.update(|s| {
            s.phase = ReshardPhase::CleaningUp;
            s.updated_ms = now_ms_u64();
        });

        let mut retired_generation = None;
        if has_retirement {
            let active_client = current_client_owner.as_deref().unwrap_or(client);
            wait_for_drain_reclamation(active_client, &current_doc.cfg, &remove_ids, end).await?;

            let drop_set: BTreeSet<&str> = remove_ids.iter().map(String::as_str).collect();
            let pruned_nodes: Vec<Node> = current_doc
                .cfg
                .storage
                .iter()
                .filter(|n| !drop_set.contains(n.id.as_str()))
                .cloned()
                .collect();

            let retire_cand = build_and_sign_candidate(
                &current_doc,
                &pruned_nodes,
                None,
                key,
                &req.output_dir,
                &format!("{op_id}-retire"),
            )?;
            let retire_receipt_path = req
                .output_dir
                .join(format!("{op_id}-gen{}.yaml", retire_cand.cfg.generation));
            publication::publish(
                active_client,
                &current_doc,
                &retire_cand,
                key,
                &retire_receipt_path,
                &pub_args,
                end,
            )
            .await
            .context("publish retired storage removal")?;

            current_doc = Signed::load(&retire_receipt_path, key.public_key().as_ref())?;
            retired_generation = Some(current_doc.cfg.generation);
            for id in &remove_ids {
                self.peers.remove(id);
            }
            self.peers.sync_deployment(&current_doc.cfg, now_ms_u64());
        }

        let receipt_path = if let Some(out) = &req.final_receipt {
            snapshot::atomic(out, &current_doc.data)?;
            Some(out.clone())
        } else {
            Some(
                req.output_dir
                    .join(format!("{op_id}-gen{}.yaml", current_doc.cfg.generation)),
            )
        };

        let now = now_ms_u64();
        self.tracker.update(|s| {
            s.phase = ReshardPhase::Completed;
            s.completed_slot_moves = s.total_slot_moves;
            s.updated_ms = now;
            s.to_generation = current_doc.cfg.generation;
            s.last_error = None;
        });

        Ok(ScaleOutcome {
            status: self.tracker.snapshot(),
            plan,
            dry_run: false,
            overlap_generation,
            final_generation: current_doc.cfg.generation,
            retired_generation,
            receipt_path,
            caught_up_members,
        })
    }
}

struct TargetSelection {
    nodes: Vec<Node>,
    added: Vec<Node>,
    remove_ids: Vec<String>,
    keep_standby: bool,
}

fn compute_target_nodes(current: &[Node], action: &ScaleAction) -> Result<TargetSelection> {
    let mut nodes = current.to_vec();
    match action {
        ScaleAction::Add {
            nodes: add,
            promote_standby,
        } => {
            ensure!(
                !add.is_empty() || !promote_standby.is_empty(),
                "scale-add requires at least one node to add or promote"
            );
            let mut promoted_or_added = Vec::new();
            for id in promote_standby {
                let n = nodes
                    .iter_mut()
                    .find(|n| n.id == *id)
                    .with_context(|| format!("unknown standby node {id}"))?;
                ensure!(n.standby, "storage node {id} is already active");
                n.standby = false;
                promoted_or_added.push(n.clone());
            }
            for new_node in add {
                ensure!(
                    !nodes.iter().any(|n| n.id == new_node.id),
                    "storage node {} already exists (promote standby instead)",
                    new_node.id
                );
                let mut n = new_node.clone();
                n.standby = false;
                if n.volume_id.is_empty() {
                    n.volume_id = format!("{:032x}", u128::from_le_bytes(Id::new().bytes()));
                }
                promoted_or_added.push(n.clone());
                nodes.push(n);
            }
            nodes.sort_by(|a, b| a.id.cmp(&b.id));
            Ok(TargetSelection {
                nodes,
                added: promoted_or_added,
                remove_ids: Vec::new(),
                keep_standby: false,
            })
        }
        ScaleAction::Remove {
            node_ids,
            keep_standby,
        } => {
            ensure!(
                !node_ids.is_empty(),
                "scale-remove requires at least one node id"
            );
            let mut unique = BTreeSet::new();
            for id in node_ids {
                ensure!(unique.insert(id.as_str()), "duplicate remove node id {id}");
                let n = nodes
                    .iter_mut()
                    .find(|n| n.id == *id)
                    .with_context(|| format!("unknown storage node {id}"))?;
                if !*keep_standby || !n.standby {
                    n.standby = true;
                }
            }
            Ok(TargetSelection {
                nodes,
                added: Vec::new(),
                remove_ids: node_ids.clone(),
                keep_standby: *keep_standby,
            })
        }
        ScaleAction::Rebalance { weights } => {
            if weights.is_empty() {
                for n in &mut nodes {
                    if !n.standby {
                        n.weight = 100;
                    }
                }
            } else {
                for (id, &w) in weights {
                    ensure!((1..=10000).contains(&w), "weight out of range for {id}");
                    let n = nodes
                        .iter_mut()
                        .find(|n| n.id == *id)
                        .with_context(|| format!("unknown storage node {id}"))?;
                    ensure!(
                        !n.standby,
                        "cannot set active rebalance weight on standby {id}"
                    );
                    n.weight = w;
                }
            }
            Ok(TargetSelection {
                nodes,
                added: Vec::new(),
                remove_ids: Vec::new(),
                keep_standby: false,
            })
        }
    }
}

fn slot_migration_batches(moves: &[SlotTransfer]) -> Vec<(Shard, Shard, usize)> {
    let mut per_slot: BTreeMap<Shard, usize> = BTreeMap::new();
    for m in moves {
        *per_slot.entry(m.slot).or_insert(0) += 1;
    }
    if per_slot.is_empty() {
        return Vec::new();
    }
    let max_batch = (per_slot.len() / 8).clamp(1, 64);
    let mut batches = Vec::new();
    let mut iter = per_slot.into_iter();
    if let Some((first_slot, first_cnt)) = iter.next() {
        let (mut run_start, mut run_end, mut run_transfers) =
            (first_slot, first_slot + 1, first_cnt);
        for (slot, cnt) in iter {
            if slot == run_end && ((run_end - run_start) as usize) < max_batch {
                run_end += 1;
                run_transfers += cnt;
            } else {
                batches.push((run_start, run_end, run_transfers));
                run_start = slot;
                run_end = slot + 1;
                run_transfers = cnt;
            }
        }
        batches.push((run_start, run_end, run_transfers));
    }
    batches
}

async fn wait_for_drain_reclamation(
    client: &Client,
    cfg: &Deployment,
    remove_ids: &[String],
    end: Instant,
) -> Result<()> {
    let targets: Vec<(&str, NodeId)> = remove_ids
        .iter()
        .map(|id| Ok((id.as_str(), cfg.named(id)?.number())))
        .collect::<Result<_>>()?;
    loop {
        ensure!(
            Instant::now() < end,
            "timed out waiting for drained storage reclamation"
        );
        let loads = client.observe(client.deadline().min(end)).await;
        let drained = targets.iter().all(|&(_, num)| {
            loads.get(&num).is_some_and(|h| {
                h.slots.is_empty() && h.pending_deletes == 0 && h.pending_purges.is_empty()
            })
        });
        if drained {
            return Ok(());
        }
        sleep(Duration::from_millis(50)).await;
    }
}

fn build_and_sign_candidate(
    parent: &Signed,
    storage_nodes: &[Node],
    previous_weights: Option<&BTreeMap<String, u32>>,
    key: &Ed25519KeyPair,
    work_dir: &Path,
    tag: &str,
) -> Result<Signed> {
    let mut raw: Value = serde_json::to_value(serde_yaml_ng::from_slice::<serde_yaml_ng::Value>(
        &parent.data,
    )?)?;
    let root = raw.as_object_mut().context("deployment root must be map")?;
    root.remove("activation");

    let cluster = root
        .get_mut("cluster")
        .and_then(Value::as_object_mut)
        .context("deployment missing cluster object")?;
    for k in [
        "jwt_keys",
        "configuration_digest",
        "signature",
        "coverage_digest",
        "valid_until",
        "issued_at",
        "generation",
        "parent_digest",
    ] {
        cluster.remove(k);
    }
    let lease_secs = (parent.cfg.valid_until - parent.cfg.issued_at).clamp(60, 604800);
    cluster.insert("lease_seconds".into(), json!(lease_secs));

    let routing = cluster
        .get_mut("routing")
        .and_then(Value::as_object_mut)
        .context("deployment missing cluster.routing")?;
    routing.remove("previous_ranges");
    match previous_weights {
        Some(prev) => {
            routing.insert("previous".into(), json!(prev));
        }
        None => {
            routing.remove("previous");
        }
    }

    // Preserve existing raw JSON entries for untouched nodes so can_roll() stays true.
    let existing_raw: BTreeMap<String, Value> = cluster
        .get("storage_nodes")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    item.get("id")
                        .and_then(Value::as_str)
                        .map(|id| (id.to_owned(), item.clone()))
                })
                .collect()
        })
        .unwrap_or_default();

    let mut updated_nodes = Vec::with_capacity(storage_nodes.len());
    for node in storage_nodes {
        let mut entry = if let Some(prev_val) = existing_raw.get(&node.id) {
            prev_val.clone()
        } else {
            serde_json::to_value(node)?
        };
        let obj = entry
            .as_object_mut()
            .context("storage_nodes entry must be object")?;
        obj.insert("weight".into(), json!(node.weight));
        obj.insert("standby".into(), json!(node.standby));
        if obj
            .get("volume_id")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
            && !node.volume_id.is_empty()
        {
            obj.insert("volume_id".into(), json!(node.volume_id));
        }
        updated_nodes.push(entry);
    }
    cluster.insert("storage_nodes".into(), Value::Array(updated_nodes));

    let parent_path = work_dir.join(format!("{tag}-parent.yaml"));
    let input_path = work_dir.join(format!("{tag}-input.yaml"));
    snapshot::atomic(&parent_path, &parent.data)?;
    snapshot::atomic(&input_path, serde_yaml_ng::to_string(&raw)?.as_bytes())?;
    let signed = manifest::sign(&input_path, Some(&parent_path), key)?;
    let _ = fs::remove_file(&parent_path);
    let _ = fs::remove_file(&input_path);
    Ok(signed)
}

/// Storage node descriptor accepted by `POST /api/v1/admin/cluster/scale`
/// (wire-compatible with the ZeroMetrics Kubernetes Operator `ScaleNode`).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct HttpScaleNode {
    pub id: String,
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub zone: String,
    #[serde(default)]
    pub weight: Option<u32>,
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
}

/// Request payload for `POST /api/v1/admin/cluster/scale`
/// (wire-compatible with the ZeroMetrics Kubernetes Operator `ScaleRequest`).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HttpScaleRequest {
    pub action: String,
    pub nodes: Vec<HttpScaleNode>,
    pub node_ids: Vec<String>,
    pub promote_standby: Vec<String>,
    pub weights: BTreeMap<String, u32>,
    pub keep_standby: bool,
    pub dry_run: bool,
    pub operation_id: Option<String>,
}

/// Response payload for `POST /api/v1/admin/cluster/scale`
/// (exposes top-level `operation_id`, `phase`, `message` for the K8s Operator
/// AND standard Prometheus `status`/`data` envelope for CLI and Web UI clients).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HttpScaleResponse {
    pub status: &'static str,
    pub operation_id: String,
    pub phase: ReshardPhase,
    pub message: String,
    pub data: Value,
}

/// Validates and plans an HTTP `POST /api/v1/admin/cluster/scale` request against
/// the active [`Deployment`], updating live [`ReshardTracker`] and [`PeerRegistry`]
/// when not `dry_run`.
pub fn handle_http_scale(
    cfg: &Deployment,
    tracker: &ReshardTracker,
    peers: &PeerRegistry,
    req: HttpScaleRequest,
) -> std::result::Result<
    (axum::http::StatusCode, HttpScaleResponse),
    (axum::http::StatusCode, String),
> {
    use axum::http::StatusCode;
    let current_route = cfg.route().map_err(|e| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("invalid active route: {e}"),
        )
    })?;
    if current_route.pending.is_some() {
        return Err((
            StatusCode::CONFLICT,
            "cannot start cluster scale while a ring transition is already pending".into(),
        ));
    }

    let action_norm = req.action.trim().to_ascii_lowercase();
    let scale_action = match action_norm.as_str() {
        "add" | "scale_add" | "scale-add" => {
            let mut add_nodes = Vec::new();
            let mut promote = req.promote_standby.clone();
            for item in &req.nodes {
                let id = item.id.trim();
                if id.is_empty() {
                    return Err((
                        StatusCode::BAD_REQUEST,
                        "scale node id must not be empty".into(),
                    ));
                }
                if let Some(existing) = cfg.storage.iter().find(|n| n.id == id) {
                    if existing.standby {
                        if !promote.iter().any(|p| p == id) {
                            promote.push(id.to_owned());
                        }
                    } else {
                        return Err((
                            StatusCode::BAD_REQUEST,
                            format!("storage node {id} is already active"),
                        ));
                    }
                } else {
                    if item.address.trim().is_empty() || item.zone.trim().is_empty() {
                        return Err((
                            StatusCode::BAD_REQUEST,
                            format!("new storage node {id} requires non-empty address and zone"),
                        ));
                    }
                    add_nodes.push(Node {
                        id: id.to_owned(),
                        zone: item.zone.trim().to_owned(),
                        rpc: item.address.trim().to_owned(),
                        dns_srv: None,
                        weight: item.weight.unwrap_or(100),
                        volume_id: String::new(),
                        object_stores: BTreeMap::new(),
                        data_dir: item
                            .data_dir
                            .clone()
                            .unwrap_or_else(|| PathBuf::from("/var/lib/zerometrics")),
                        standby: false,
                        capacity_bytes: None,
                    });
                }
            }
            if add_nodes.is_empty() && promote.is_empty() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "scale add requires at least one node".into(),
                ));
            }
            ScaleAction::Add {
                nodes: add_nodes,
                promote_standby: promote,
            }
        }
        "remove" | "scale_remove" | "scale-remove" | "drain" => {
            let mut ids = Vec::new();
            for id in req
                .node_ids
                .iter()
                .map(String::as_str)
                .chain(req.nodes.iter().map(|n| n.id.as_str()))
            {
                let trimmed = id.trim();
                if !trimmed.is_empty() && !ids.iter().any(|x| x == trimmed) {
                    ids.push(trimmed.to_owned());
                }
            }
            if ids.is_empty() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    "scale remove requires at least one node id".into(),
                ));
            }
            ScaleAction::Remove {
                node_ids: ids,
                keep_standby: req.keep_standby,
            }
        }
        "rebalance" => {
            let mut weights = req.weights.clone();
            for n in &req.nodes {
                if let Some(w) = n.weight
                    && !n.id.trim().is_empty()
                {
                    weights.insert(n.id.trim().to_owned(), w);
                }
            }
            ScaleAction::Rebalance { weights }
        }
        other => {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("unsupported scale action {other:?}; expected add, remove, or rebalance"),
            ));
        }
    };

    let target = compute_target_nodes(&cfg.storage, &scale_action)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let all_names = node_name_map(cfg.storage.iter().chain(target.nodes.iter()));
    let plan = plan_rebalance_inner(
        &current_route.ring,
        &target.nodes,
        Some(&all_names),
        cfg.placement.distinct_zones,
        cfg.write_mode,
    )
    .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;

    let now = now_ms_u64();
    let op_id = req
        .operation_id
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("scale-g{}-{now}", cfg.generation));

    let cur_phase = tracker.snapshot().phase;
    if !req.dry_run
        && matches!(
            cur_phase,
            ReshardPhase::Planning
                | ReshardPhase::StagingOverlap
                | ReshardPhase::Migrating
                | ReshardPhase::Verifying
                | ReshardPhase::CuttingOver
                | ReshardPhase::CleaningUp
        )
    {
        return Err((
            StatusCode::CONFLICT,
            format!("cluster scale operation already in progress (phase={cur_phase:?})"),
        ));
    }

    let (http_code, phase, message) = if req.dry_run {
        (
            StatusCode::OK,
            ReshardPhase::Planning,
            format!(
                "dry-run scale {action_norm}: {} slot moves across {} slots",
                plan.moves.len(),
                plan.moved_slots
            ),
        )
    } else if plan.is_noop() && target.remove_ids.is_empty() {
        tracker.update(|s| {
            s.phase = ReshardPhase::Completed;
            s.operation_id = Some(op_id.clone());
            s.started_ms = now;
            s.updated_ms = now;
            s.total_slot_moves = 0;
            s.completed_slot_moves = 0;
            s.bytes_migrated = 0;
            s.last_error = None;
            s.from_generation = cfg.generation;
            s.to_generation = cfg.generation;
        });
        (
            StatusCode::OK,
            ReshardPhase::Completed,
            "cluster ring already matches target placement (no slot moves required)".into(),
        )
    } else {
        for id in &target.remove_ids {
            peers.mark_draining(id, now);
        }
        for node in &target.added {
            peers.register_seed(
                node.id.clone(),
                super::discovery::PeerRole::Storage,
                node.rpc.clone(),
                None,
                node.zone.clone(),
                now,
            );
        }
        let has_retire = !target.remove_ids.is_empty() && !target.keep_standby;
        let to_gen = cfg.generation + 2 + u64::from(has_retire);
        tracker.update(|s| {
            s.phase = ReshardPhase::StagingOverlap;
            s.operation_id = Some(op_id.clone());
            s.started_ms = now;
            s.updated_ms = now;
            s.total_slot_moves = plan.moves.len();
            s.completed_slot_moves = 0;
            s.bytes_migrated = 0;
            s.last_error = None;
            s.from_generation = cfg.generation;
            s.to_generation = to_gen;
        });
        (
            StatusCode::ACCEPTED,
            ReshardPhase::StagingOverlap,
            format!(
                "accepted scale {action_norm}: planned {} slot moves across {} slots (target generation {to_gen})",
                plan.moves.len(),
                plan.moved_slots
            ),
        )
    };

    let data = json!({
        "operation_id": op_id,
        "phase": phase,
        "message": message,
        "dry_run": req.dry_run,
        "plan": plan.summary_json(),
        "reshard": tracker.status_json(cfg),
    });
    Ok((
        http_code,
        HttpScaleResponse {
            status: "success",
            operation_id: op_id,
            phase,
            message,
            data,
        },
    ))
}

/// Parses an inline node descriptor of the form
/// `id=store-4,zone=z3,address=127.0.0.6:9104,data_dir=/var/lib/zm/store-4[,weight=100][,volume_id=...]`.
pub(super) fn parse_inline_node(spec: &str) -> Result<Node> {
    let mut kv = BTreeMap::new();
    for pair in spec.split(';') {
        for part in pair.split(',') {
            let Some((k, v)) = part.split_once('=') else {
                bail!("expected key=value in node spec: {part}");
            };
            kv.insert(k.trim(), v.trim());
        }
    }
    let id = kv.get("id").context("node spec missing id")?.to_string();
    let zone = kv
        .get("zone")
        .context("node spec missing zone")?
        .to_string();
    let rpc = kv
        .get("address")
        .or_else(|| kv.get("rpc"))
        .context("node spec missing address")?
        .to_string();
    let data_dir = PathBuf::from(kv.get("data_dir").context("node spec missing data_dir")?);
    let weight = kv
        .get("weight")
        .map(|v| v.parse::<u32>())
        .transpose()
        .context("bad node weight")?
        .unwrap_or(100);
    let volume_id = kv
        .get("volume_id")
        .map(|s| (*s).to_owned())
        .unwrap_or_default();
    let dns_srv = kv.get("dns_srv").map(|s| (*s).to_owned());
    let capacity_bytes = kv
        .get("capacity_bytes")
        .map(|v| v.parse::<u64>())
        .transpose()
        .context("bad capacity_bytes")?;
    Ok(Node {
        id,
        zone,
        rpc,
        dns_srv,
        weight,
        volume_id,
        object_stores: BTreeMap::new(),
        data_dir,
        standby: false,
        capacity_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cluster::{
            Hub, LocalQueries,
            discovery::{DiscoveryMode, PeerState},
            service::Service,
            volume::{Mount, Volume},
            wire::Scan,
        },
        model::{Batch, NAME, SampleRef},
        storage::Stats,
        tenant::{
            TenantId,
            auth::{Action, Grant, Principal},
        },
    };
    use std::{net::TcpListener, process::Command, sync::atomic::AtomicBool};
    use tokio::sync::{Semaphore, oneshot};

    fn make_node(idx: u32, zone: &str) -> Node {
        Node {
            id: format!("store-{idx}"),
            zone: zone.to_owned(),
            rpc: format!("127.0.0.{}:{}", idx + 2, 9100 + idx),
            dns_srv: None,
            weight: 100,
            volume_id: format!("{:032x}", (idx + 1) as u128),
            object_stores: BTreeMap::new(),
            data_dir: PathBuf::from(format!("/var/lib/zm/store-{idx}")),
            standby: false,
            capacity_bytes: None,
        }
    }

    fn seed_ring(nodes: &[Node], slots: u32) -> Ring {
        let base = Ring {
            version: 0,
            slots,
            ranges: (0..slots)
                .map(|s| Range {
                    start: s,
                    end: s + 1,
                    owners: vec![],
                    spares: vec![],
                })
                .collect(),
            active: BTreeSet::new(),
        };
        let min_z = nodes
            .iter()
            .filter(|n| !n.standby)
            .map(|n| n.zone.as_str())
            .collect::<BTreeSet<_>>()
            .len()
            .min(3);
        plan_rebalance(&base, nodes, min_z).unwrap().next_ring
    }

    fn assert_rf3_and_zones(ring: &Ring, nodes: &[Node], min_zones: usize) {
        let by_id: BTreeMap<NodeId, &Node> = nodes
            .iter()
            .filter(|n| !n.standby)
            .map(|n| (n.number(), n))
            .collect();
        let avail_zones: BTreeSet<&str> = by_id.values().map(|n| n.zone.as_str()).collect();
        let expected_zones = avail_zones.len().min(3).max(min_zones.min(3));
        assert_eq!(ring.active.len(), by_id.len());
        let mut covered = 0u32;
        for range in &ring.ranges {
            assert_eq!(range.start, covered);
            assert_eq!(range.owners.len(), 3, "slot {} must have RF3", range.start);
            let owner_set: BTreeSet<NodeId> = range.owners.iter().copied().collect();
            assert_eq!(owner_set.len(), 3, "owners must be distinct");
            let mut hosts = BTreeSet::new();
            let mut zones = BTreeSet::new();
            for &owner in &range.owners {
                let meta = by_id[&owner];
                assert!(ring.active.contains(&owner));
                assert!(hosts.insert(host_key(&meta.rpc)), "duplicate host");
                zones.insert(meta.zone.as_str());
            }
            assert!(
                zones.len() >= expected_zones,
                "slot {} spanned {} zones, expected >= {}",
                range.start,
                zones.len(),
                expected_zones
            );
            covered = range.end;
        }
        assert_eq!(covered, ring.slots);
    }

    #[test]
    fn plan_rebalance_preserves_rf3_zones_and_minimal_movement_across_transitions() {
        let slots = 256;
        let nodes3: Vec<Node> = (0..3).map(|i| make_node(i, &format!("z{i}"))).collect();
        let nodes4: Vec<Node> = (0..4).map(|i| make_node(i, &format!("z{i}"))).collect();
        let nodes5: Vec<Node> = (0..5).map(|i| make_node(i, &format!("z{i}"))).collect();
        let nodes6: Vec<Node> = (0..6).map(|i| make_node(i, &format!("z{i}"))).collect();

        let r3 = seed_ring(&nodes3, slots);
        assert_rf3_and_zones(&r3, &nodes3, 3);

        // 3 -> 4: ~25% of replicas move (well under 40%), never reshuffling all slots.
        let p34 = plan_rebalance(&r3, &nodes4, 3).unwrap();
        assert_rf3_and_zones(&p34.next_ring, &nodes4, 3);
        let ratio34 = p34.replica_movement_ratio();
        assert!(
            (0.15..0.35).contains(&ratio34),
            "3->4 replica movement ratio {ratio34:.3} out of minimal bound"
        );
        // Every transfer must target the newly added node store-3!
        let new4_id = nodes4[3].number();
        assert!(
            p34.moves.iter().all(|m| m.to_node == new4_id),
            "3->4 must only move replicas to newly added node"
        );

        // 4 -> 5: ~20% of replicas move, only targeting store-4.
        let p45 = plan_rebalance(&p34.next_ring, &nodes5, 3).unwrap();
        assert_rf3_and_zones(&p45.next_ring, &nodes5, 3);
        let ratio45 = p45.replica_movement_ratio();
        assert!(
            (0.10..0.30).contains(&ratio45),
            "4->5 replica movement ratio {ratio45:.3} out of minimal bound"
        );
        let new5_id = nodes5[4].number();
        assert!(p45.moves.iter().all(|m| m.to_node == new5_id));

        // 5 -> 6: ~16.7% of replicas move, only targeting store-5.
        let p56 = plan_rebalance(&p45.next_ring, &nodes6, 3).unwrap();
        assert_rf3_and_zones(&p56.next_ring, &nodes6, 3);
        let ratio56 = p56.replica_movement_ratio();
        assert!(
            (0.08..0.28).contains(&ratio56),
            "5->6 replica movement ratio {ratio56:.3} out of minimal bound"
        );
        let new6_id = nodes6[5].number();
        assert!(p56.moves.iter().all(|m| m.to_node == new6_id));

        // 6 -> 4: only replicas leaving the 2 removed nodes move (~33%), surviving owners stay put!
        let p64 = plan_rebalance(&p56.next_ring, &nodes4, 3).unwrap();
        assert_rf3_and_zones(&p64.next_ring, &nodes4, 3);
        let removed64: BTreeSet<NodeId> = BTreeSet::from([nodes6[4].number(), nodes6[5].number()]);
        assert!(
            p64.moves.iter().all(|m| removed64.contains(&m.from_node)),
            "6->4 must only evacuate replicas from removed nodes"
        );
        let ratio64 = p64.replica_movement_ratio();
        assert!(
            (0.20..0.45).contains(&ratio64),
            "6->4 replica movement ratio {ratio64:.3} out of bound"
        );

        // 4 -> 3: deterministic round-trip back to original 3-node ring!
        let p43 = plan_rebalance(&p64.next_ring, &nodes3, 3).unwrap();
        assert_rf3_and_zones(&p43.next_ring, &nodes3, 3);
        assert!(p43.moves.iter().all(|m| m.from_node == new4_id));
        for (a, b) in r3.ranges.iter().zip(p43.next_ring.ranges.iter()) {
            let sa: BTreeSet<_> = a.owners.iter().copied().collect();
            let sb: BTreeSet<_> = b.owners.iter().copied().collect();
            assert_eq!(sa, sb);
        }

        // Re-planning with identical target nodes is an exact zero-move no-op.
        let noop = plan_rebalance(&p43.next_ring, &nodes3, 3).unwrap();
        assert!(noop.is_noop());
        assert_eq!(noop.moves.len(), 0);
    }

    #[test]
    fn plan_rebalance_rejects_unsafe_scale_down_and_zone_violations() {
        let nodes4: Vec<Node> = (0..4).map(|i| make_node(i, &format!("z{i}"))).collect();
        let ring4 = seed_ring(&nodes4, 64);

        // Scaling below 3 nodes (RF3) must fail.
        assert!(plan_rebalance(&ring4, &nodes4[..2], 2).is_err());
        assert!(
            plan_scale_remove(&ring4, &nodes4, &["store-2".into(), "store-3".into()], 2).is_err()
        );

        // Violating min_zones=3 when only 2 distinct zones remain must fail.
        let two_zone_nodes = vec![
            make_node(0, "z0"),
            make_node(1, "z0"),
            make_node(2, "z1"),
            make_node(3, "z1"),
        ];
        assert!(plan_rebalance(&ring4, &two_zone_nodes, 3).is_err());

        // When min_zones=2 is explicitly allowed, 2-zone spread works and never puts all 3 in 1 zone.
        let ok_two_zone = plan_rebalance(&ring4, &two_zone_nodes, 2).unwrap();
        assert_rf3_and_zones(&ok_two_zone.next_ring, &two_zone_nodes, 2);

        // Duplicate host violation must fail.
        let mut dup_host = nodes4[..3].to_vec();
        dup_host[2].rpc = dup_host[0].rpc.clone();
        assert!(plan_rebalance(&ring4, &dup_host, 3).is_err());
    }

    #[test]
    fn plan_rebalance_property_scale_steps_preserve_invariants_and_bounded_movement() {
        // Deterministic multi-seed property check over varying slot counts and 3-zone vs N-zone topologies.
        for &slots in &[32u32, 64, 128, 256] {
            for shared_three_zones in [false, true] {
                let mk = |count: u32| -> Vec<Node> {
                    (0..count)
                        .map(|i| {
                            let z = if shared_three_zones {
                                format!("z{}", i % 3)
                            } else {
                                format!("z{i}")
                            };
                            make_node(i, &z)
                        })
                        .collect()
                };
                let mut cur_nodes = mk(3);
                let mut cur_ring = seed_ring(&cur_nodes, slots);
                assert_rf3_and_zones(&cur_ring, &cur_nodes, 3);

                // Scale out 3 -> 4 -> 5 -> 6.
                for next_n in 4..=6u32 {
                    let next_nodes = mk(next_n);
                    let plan = plan_rebalance(&cur_ring, &next_nodes, 3).unwrap();
                    assert_rf3_and_zones(&plan.next_ring, &next_nodes, 3);
                    let added_id = next_nodes[(next_n - 1) as usize].number();
                    assert!(
                        plan.moves.iter().all(|m| m.to_node == added_id),
                        "scale-out to {next_n} moved replicas to non-new node"
                    );
                    assert!(
                        plan.replica_movement_ratio() < 0.40,
                        "scale-out to {next_n} exceeded 40% replica movement: {:.3}",
                        plan.replica_movement_ratio()
                    );
                    cur_ring = plan.next_ring;
                    cur_nodes = next_nodes;
                }

                // Scale back 6 -> 4 -> 3.
                for next_n in [4u32, 3] {
                    let next_nodes = mk(next_n);
                    let removed: BTreeSet<NodeId> = cur_nodes[next_n as usize..]
                        .iter()
                        .map(Node::number)
                        .collect();
                    let plan = plan_rebalance(&cur_ring, &next_nodes, 3).unwrap();
                    assert_rf3_and_zones(&plan.next_ring, &next_nodes, 3);
                    assert!(
                        plan.moves.iter().all(|m| removed.contains(&m.from_node)),
                        "scale-in to {next_n} shuffled surviving owners"
                    );
                    cur_ring = plan.next_ring;
                    cur_nodes = next_nodes;
                }
            }
        }
    }

    struct DummyQueries;
    impl LocalQueries for DummyQueries {
        fn local_queries(&self, _grant: Grant, _cancel: Option<&str>) -> Value {
            json!({"queries": []})
        }
    }

    fn free_port(ip: &str) -> u16 {
        TcpListener::bind(format!("{ip}:0"))
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    fn gen_dev_certs(dir: &Path, names: &[&str]) -> Result<()> {
        fs::create_dir_all(dir)?;
        let status = Command::new("openssl")
            .current_dir(dir)
            .args([
                "req",
                "-x509",
                "-newkey",
                "ec",
                "-pkeyopt",
                "ec_paramgen_curve:P-256",
                "-nodes",
                "-days",
                "7",
                "-subj",
                "/CN=ZeroMetrics test",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
                "-keyout",
                "ca.key",
                "-out",
                "ca.crt",
            ])
            .output()
            .context("spawn openssl CA")?;
        ensure!(
            status.status.success(),
            "openssl CA failed: {}",
            String::from_utf8_lossy(&status.stderr)
        );
        for name in names {
            let ext = format!(
                "basicConstraints=CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=DNS:{name}\n"
            );
            fs::write(dir.join("extensions"), ext)?;
            let csr = Command::new("openssl")
                .current_dir(dir)
                .args([
                    "req",
                    "-new",
                    "-nodes",
                    "-newkey",
                    "ec",
                    "-pkeyopt",
                    "ec_paramgen_curve:P-256",
                    "-keyout",
                    &format!("{name}.key"),
                    "-out",
                    "request.csr",
                    "-subj",
                    &format!("/CN={name}"),
                ])
                .output()?;
            ensure!(
                csr.status.success(),
                "openssl csr {name}: {}",
                String::from_utf8_lossy(&csr.stderr)
            );
            let sign = Command::new("openssl")
                .current_dir(dir)
                .args([
                    "x509",
                    "-req",
                    "-days",
                    "6",
                    "-in",
                    "request.csr",
                    "-CA",
                    "ca.crt",
                    "-CAkey",
                    "ca.key",
                    "-CAcreateserial",
                    "-out",
                    &format!("{name}.crt"),
                    "-extfile",
                    "extensions",
                ])
                .output()?;
            ensure!(
                sign.status.success(),
                "openssl sign {name}: {}",
                String::from_utf8_lossy(&sign.stderr)
            );
        }
        let _ = fs::remove_file(dir.join("ca.key"));
        let _ = fs::remove_file(dir.join("ca.srl"));
        let _ = fs::remove_file(dir.join("request.csr"));
        let _ = fs::remove_file(dir.join("extensions"));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn live_cluster_end_to_end_online_scale_out_and_scale_in_preserves_data_and_rf3()
    -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path();
        let identity = root.join("identity");
        let names = [
            "store-0", "store-1", "store-2", "store-3", "insert-0", "select-0", "admin-0",
            "repair-0", "backup-0",
        ];
        gen_dev_certs(&identity, &names)?;

        // Generate cluster signing key and JWT issuer public key.
        let secret_key_path = root.join("signing.der");
        let pub_key_path = root.join("deployment.pub");
        manifest::keygen(&secret_key_path, &pub_key_path)?;
        let signing_key = manifest::private(&secret_key_path)?;
        let pub_key: Arc<[u8]> = fs::read(&pub_key_path)?.into();

        let rng = ring::rand::SystemRandom::new();
        let issuer_pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).unwrap();
        let issuer_kp = Ed25519KeyPair::from_pkcs8(issuer_pkcs8.as_ref()).unwrap();
        let issuer_pub_path = root.join("issuer.pub");
        fs::write(&issuer_pub_path, issuer_kp.public_key().as_ref())?;

        // Build genesis deployment with 3 active storage nodes + 1 standby node in 4 zones.
        let storage_specs: Vec<Value> = (0..4u32)
            .map(|i| {
                let ip = format!("127.0.0.{}", i + 2);
                let port = free_port(&ip);
                json!({
                    "id": format!("store-{i}"),
                    "zone": format!("z{i}"),
                    "address": format!("{ip}:{port}"),
                    "data_dir": root.join(format!("data-store-{i}")),
                    "weight": 100,
                    "standby": i == 3,
                })
            })
            .collect();
        let ins_mgmt = format!("127.0.0.10:{}", free_port("127.0.0.10"));
        let sel_mgmt = format!("127.0.0.11:{}", free_port("127.0.0.11"));
        let cluster_id = format!("autoscale-e2e-{}", std::process::id());
        let genesis_input = json!({
            "api_version": "zerometrics/v6",
            "cluster": {
                "id": cluster_id,
                "replication_factor": 3,
                "write_mode": "quorum",
                "storage_nodes": storage_specs,
                "routing": {
                    "algorithm": "rendezvous",
                    "virtual_slots": 8,
                    "ranges": 8
                }
            },
            "auth": {
                "mode": "jwt",
                "key_ref": issuer_pub_path,
                "issuer": "zm-test",
                "audience": "zm-test"
            },
            "tenants": [
                {
                    "id": "101",
                    "name": "tenant-101"
                }
            ],
            "ingest": {
                "replicas": 1,
                "http_addr": "127.0.0.1:18428",
                "grpc_addr": "127.0.0.1:14317"
            },
            "query": {
                "replicas": 1,
                "http_addr": "127.0.0.1:18429",
                "require_complete": true,
                "max_samples": 50_000_000,
                "query_memory_mib": 64,
                "query_max_series": 100_000
            },
            "policy": {},
            "placement": {
                "distinct_hosts": true,
                "distinct_zones": 3
            },
            "resources": {
                "block_cache_mib": 16,
                "max_ingest_mib": 64,
                "request_timeout_ms": 6000,
                "discovery": {
                    "mode": "static",
                    "poll_interval_ms": 1000,
                    "lease_ttl_ms": 15000
                }
            },
            "transport": {
                "mutual_tls": true,
                "identity_dir": identity,
                "clients": ["insert-0", "select-0", "admin-0", "repair-0", "backup-0"],
                "management": {
                    "insert-0": ins_mgmt,
                    "select-0": sel_mgmt
                }
            }
        });
        let gen1_in = root.join("gen1.input.yaml");
        fs::write(&gen1_in, serde_yaml_ng::to_string(&genesis_input)?)?;
        let gen1 = manifest::sign(&gen1_in, None, &signing_key)?;
        let gen1_path = root.join("gen1.yaml");
        snapshot::atomic(&gen1_path, &gen1.data)?;

        // Launch all 4 live storage volumes + RPC servers.
        struct ClusterGuard {
            stop_txs: Vec<oneshot::Sender<()>>,
            vol_handles: Vec<super::super::volume::Handle>,
            server_tasks: Vec<tokio::task::JoinHandle<()>>,
        }
        impl Drop for ClusterGuard {
            fn drop(&mut self) {
                for tx in self.stop_txs.drain(..) {
                    let _ = tx.send(());
                }
                for t in self.server_tasks.drain(..) {
                    t.abort();
                }
                for h in &self.vol_handles {
                    h.shutdown();
                }
            }
        }
        let mut guard = ClusterGuard {
            stop_txs: Vec::new(),
            vol_handles: Vec::new(),
            server_tasks: Vec::new(),
        };
        let mut vol_workers = Vec::new();

        for i in 0..4u32 {
            let id = format!("store-{i}");
            let state_dir = root.join(format!("state-{id}"));
            fs::create_dir_all(&state_dir)?;
            let local =
                publication::Local::open(state_dir, pub_key.clone(), id.clone(), gen1.clone())?;
            let cfg_i = gen1.for_node(&id)?;
            let num = cfg_i.named(&id)?.number();
            let data_dir = cfg_i.named(&id)?.data_dir.clone();
            let net = Network::new(cfg_i.clone(), id.clone())?;
            net.publication.set(local.clone()).ok().unwrap();
            let net_vol = net.clone();
            let vol = tokio::task::spawn_blocking(move || {
                Volume::open(&data_dir, &net_vol, num, Mount::Initialize)
            })
            .await??;
            let handle = vol.handle();
            local.storage(handle.clone())?;
            let worker = tokio::task::spawn_blocking(move || vol.run());
            let svc = Arc::new(Service {
                net: net.clone(),
                local: handle.clone(),
                pushdown: false,
                scans: Arc::new(Semaphore::new(8)),
                diagnostics: Arc::new(Semaphore::new(2)),
                windows: Arc::new(Semaphore::new(4)),
                cold_windows: Arc::new(Semaphore::new(4)),
                writes: Arc::new(Semaphore::new(64 << 20)),
            });
            let (tx, rx) = oneshot::channel::<()>();
            let srv = tokio::spawn(async move {
                let _ = net
                    .serve(svc, async move {
                        let _ = rx.await;
                    })
                    .await;
            });
            guard.stop_txs.push(tx);
            guard.vol_handles.push(handle);
            guard.server_tasks.push(srv);
            vol_workers.push(worker);
        }

        // Launch live insert-0 and select-0 gateway hubs with management RPC endpoints.
        let dummy_queries: Arc<dyn LocalQueries> = Arc::new(DummyQueries);
        let mut hubs = BTreeMap::new();
        for gw_id in ["insert-0", "select-0"] {
            let state_dir = root.join(format!("state-{gw_id}"));
            fs::create_dir_all(&state_dir)?;
            let local =
                publication::Local::open(state_dir, pub_key.clone(), gw_id.into(), gen1.clone())?;
            let net = Network::new(gen1.for_node(gw_id)?, gw_id.into())?;
            net.publication.set(local.clone()).ok().unwrap();
            let hub = Hub::new(net.clone(), false);
            local.gateway(&hub)?;
            let hub_srv = hub.clone();
            let dq = Arc::downgrade(&dummy_queries);
            let srv = tokio::spawn(async move {
                let _ = hub_srv.serve_management(dq).await;
            });
            guard.server_tasks.push(srv);
            hubs.insert(gw_id, hub);
        }

        let insert_hub = hubs["insert-0"].clone();
        let select_hub = hubs["select-0"].clone();

        // Wait until gateways witness the 3 active storage nodes.
        let wait_deadline = Instant::now() + Duration::from_secs(15);
        while !insert_hub.ready() || !select_hub.ready() {
            ensure!(
                Instant::now() < wait_deadline,
                "gateways did not become ready"
            );
            sleep(Duration::from_millis(50)).await;
        }

        // Verify Hub async autoscale_status() & discovery_snapshot() work before scaling.
        let init_auto = select_hub.autoscale_status().await;
        assert_eq!(init_auto["phase"], "idle");
        assert_eq!(init_auto["ring"]["active_storage"], 3);
        assert_eq!(init_auto["ring"]["standby_storage"], 1);
        let init_disc = select_hub.discovery_snapshot().await;
        assert_eq!(init_disc["mode"], DiscoveryMode::Static.as_str());
        assert_eq!(init_disc["counts"]["total"], 6); // 4 storage + 2 gateways

        // Write 24 distinct time series (spread across all 8 slots) through insert-0.
        let tenant: TenantId = "101".parse().unwrap();
        let now_ms = crate::storage::now_ms();
        let sample_ts = now_ms - 10_000;
        let write_stats = Arc::new(Stats::default());
        let write_principal = Principal {
            id: tenant,
            subject: "autoscale-tester".into(),
            delegated: false,
            action: Action::Write,
            epoch: 1,
            request: [1; 16],
            until: now_ms + 60_000,
            label_filters: Vec::new(),
        };
        let write_ctx = insert_hub
            .resolve(write_principal)
            .await
            .map_err(|d| anyhow::anyhow!("resolve write ctx: {d:?}"))?;
        let write_gw = insert_hub.bind(write_ctx, write_stats.clone());
        let mut batch = Batch::default();
        for i in 0..24u32 {
            let sid = format!("s{i}");
            let key = batch.key(&mut [(NAME, "autoscale_metric"), ("series", &sid)])?;
            batch.push(key, SampleRef::float(sample_ts, 100.0 + f64::from(i)))?;
        }
        let outcome = write_gw
            .submit(batch, now_ms, async {})
            .await
            .map_err(|e| anyhow::anyhow!("initial write failed: {e:?}"))?;
        assert_eq!(outcome.inserted, 24);

        // Verify Gateway::status() embeds autoscale & discovery fields cleanly.
        let gw_status = write_gw.status();
        assert_eq!(gw_status["generation"], 1);
        assert_eq!(gw_status["autoscale"]["phase"], "idle");
        assert!(gw_status["discovery"]["peers"].is_array());
        drop(write_gw);

        let count_series = |hub: Arc<Hub>| async move {
            let now = crate::storage::now_ms();
            let p = Principal {
                id: tenant,
                subject: "autoscale-reader".into(),
                delegated: false,
                action: Action::Read,
                epoch: 1,
                request: [2; 16],
                until: now + 60_000,
                label_filters: Vec::new(),
            };
            let ctx = hub
                .resolve(p)
                .await
                .map_err(|d| anyhow::anyhow!("resolve read ctx: {d:?}"))?;
            let gw = hub.bind(ctx, Arc::new(Stats::default()));
            let spec = Scan::Raw {
                matchers: b"[]".to_vec(),
                lo: sample_ts - 60_000,
                hi: sample_ts + 60_000,
            };
            let res = gw
                .scan(
                    spec,
                    Instant::now() + Duration::from_secs(10),
                    Arc::new(AtomicBool::new(false)),
                )
                .await?;
            let total_points: usize = res
                .rows
                .iter()
                .map(|r| {
                    if r.column_points > 0 {
                        r.column_points as usize
                    } else if r.body.len() >= 4 {
                        u32::from_le_bytes(r.body[..4].try_into().unwrap()) as usize
                    } else {
                        0
                    }
                })
                .sum();
            Ok::<_, anyhow::Error>((res.rows.len(), total_points))
        };

        assert_eq!(count_series(select_hub.clone()).await?, (24, 24));

        // === LIVE SCALE-OUT 3 -> 4 via ReshardCoordinator ===
        let admin_net = Network::new(gen1.for_node("admin-0")?, "admin-0".into())?;
        let admin_client = Client::new(admin_net);
        let coordinator = ReshardCoordinator::from_deployment(&gen1.cfg);
        let scale_dir = root.join("scale-out");
        let gen3_out = root.join("gen3-active.yaml");
        let mut req_out = ScaleRequest::new(
            ScaleAction::Add {
                nodes: vec![],
                promote_standby: vec!["store-3".into()],
            },
            scale_dir,
        );
        req_out.final_receipt = Some(gen3_out.clone());
        req_out.repair_jobs = 2;

        let out_res = coordinator
            .execute_scale(
                &admin_client,
                &gen1,
                &signing_key,
                req_out,
                Instant::now() + Duration::from_secs(30),
            )
            .await?;

        assert_eq!(out_res.status.phase, ReshardPhase::Completed);
        assert_eq!(out_res.status.from_generation, 1);
        assert_eq!(out_res.overlap_generation, Some(2));
        assert_eq!(out_res.final_generation, 3);
        assert_eq!(
            out_res.status.completed_slot_moves,
            out_res.status.total_slot_moves
        );
        assert!(out_res.status.total_slot_moves > 0);
        assert!(out_res.status.last_error.is_none());

        // Verify gateways rolled to generation 3 with all 4 active storage nodes & RF3 intact.
        let gen3 = Signed::load(&gen3_out, &pub_key)?;
        assert_eq!(gen3.cfg.generation, 3);
        assert!(gen3.cfg.route()?.pending.is_none());
        assert_eq!(gen3.cfg.route()?.ring.active.len(), 4);
        assert_rf3_and_zones(&gen3.cfg.route()?.ring, &gen3.cfg.storage, 3);
        assert_eq!(select_hub.deployment().generation, 3);
        assert_eq!(insert_hub.deployment().generation, 3);

        // Read back ALL 24 series after scale-out -> ZERO data loss!
        assert_eq!(count_series(select_hub.clone()).await?, (24, 24));

        // Write a second point to all 24 series on the 4-node ring!
        let write_ctx2 = insert_hub
            .resolve(Principal {
                id: tenant,
                subject: "autoscale-tester".into(),
                delegated: false,
                action: Action::Write,
                epoch: 1,
                request: [3; 16],
                until: crate::storage::now_ms() + 60_000,
                label_filters: Vec::new(),
            })
            .await
            .map_err(|d| anyhow::anyhow!("resolve write ctx2: {d:?}"))?;
        let write_gw2 = insert_hub.bind(write_ctx2, write_stats.clone());
        let mut batch2 = Batch::default();
        for i in 0..24u32 {
            let sid = format!("s{i}");
            let key = batch2.key(&mut [(NAME, "autoscale_metric"), ("series", &sid)])?;
            batch2.push(
                key,
                SampleRef::float(sample_ts + 1_000, 200.0 + f64::from(i)),
            )?;
        }
        let outcome2 = write_gw2
            .submit(batch2, crate::storage::now_ms(), async {})
            .await
            .map_err(|e| anyhow::anyhow!("post-scale write failed: {e:?}"))?;
        assert_eq!(outcome2.inserted, 24);
        drop(write_gw2);
        assert_eq!(count_series(select_hub.clone()).await?, (24, 48));

        // === DRY-RUN + LIVE REBALANCE (weight adjustment on 4-node ring) ===
        let admin_net3 = Network::new(gen3.for_node("admin-0")?, "admin-0".into())?;
        assert_eq!(admin_net3.autoscale_status().await["ring"]["generation"], 3);
        assert_eq!(admin_net3.discovery_snapshot().await["mode"], "static");
        let admin_client3 = Client::new(admin_net3);
        let mut dry_req = ScaleRequest::new(
            ScaleAction::Rebalance {
                weights: BTreeMap::from([("store-0".into(), 20)]),
            },
            root.join("dry-rebalance"),
        );
        dry_req.dry_run = true;
        let dry_res = coordinator
            .execute_scale(
                &admin_client3,
                &gen3,
                &signing_key,
                dry_req,
                Instant::now() + Duration::from_secs(15),
            )
            .await?;
        assert!(dry_res.dry_run);
        assert!(!dry_res.plan.moves.is_empty());
        assert_eq!(select_hub.deployment().generation, 3);

        let gen5_out = root.join("gen5-rebalanced.yaml");
        let mut reb_req = ScaleRequest::new(
            ScaleAction::Rebalance {
                weights: BTreeMap::from([("store-0".into(), 20)]),
            },
            root.join("rebalance-live"),
        );
        reb_req.final_receipt = Some(gen5_out.clone());
        reb_req.repair_jobs = 2;
        let reb_res = coordinator
            .execute_scale(
                &admin_client3,
                &gen3,
                &signing_key,
                reb_req,
                Instant::now() + Duration::from_secs(30),
            )
            .await?;
        assert_eq!(reb_res.status.phase, ReshardPhase::Completed);
        assert_eq!(reb_res.final_generation, 5);
        let gen5 = Signed::load(&gen5_out, &pub_key)?;
        assert_eq!(gen5.cfg.named("store-0")?.weight, 20);
        assert_rf3_and_zones(&gen5.cfg.route()?.ring, &gen5.cfg.storage, 3);
        assert_eq!(count_series(select_hub.clone()).await?, (24, 48));

        // === LIVE SCALE-IN 4 -> 3 (evacuate, reclaim & retire store-3) via ReshardCoordinator ===
        let admin_net5 = Network::new(gen5.for_node("admin-0")?, "admin-0".into())?;
        let admin_client5 = Client::new(admin_net5);
        let gen8_out = root.join("gen8-retired.yaml");
        let mut req_in = ScaleRequest::new(
            ScaleAction::Remove {
                node_ids: vec!["store-3".into()],
                keep_standby: false,
            },
            root.join("scale-in"),
        );
        req_in.final_receipt = Some(gen8_out.clone());
        req_in.repair_jobs = 2;

        let in_res = coordinator
            .execute_scale(
                &admin_client5,
                &gen5,
                &signing_key,
                req_in,
                Instant::now() + Duration::from_secs(30),
            )
            .await?;

        assert_eq!(in_res.status.phase, ReshardPhase::Completed);
        assert_eq!(in_res.status.from_generation, 5);
        assert_eq!(in_res.overlap_generation, Some(6));
        assert_eq!(in_res.final_generation, 8);
        assert_eq!(in_res.retired_generation, Some(8));
        assert!(in_res.status.last_error.is_none());

        let gen8 = Signed::load(&gen8_out, &pub_key)?;
        assert_eq!(gen8.cfg.storage.len(), 3);
        assert!(gen8.cfg.named("store-3").is_err());
        assert_eq!(gen8.cfg.route()?.ring.active.len(), 3);
        assert_rf3_and_zones(&gen8.cfg.route()?.ring, &gen8.cfg.storage, 3);
        assert_eq!(select_hub.deployment().generation, 8);

        // Read back ALL 48 points across all 24 series after scale-in + retirement -> ZERO data loss!
        assert_eq!(count_series(select_hub.clone()).await?, (24, 48));

        // Verify live Hub autoscale_status reflects generation 8 and completed state.
        let final_auto = select_hub.autoscale_status().await;
        assert_eq!(final_auto["ring"]["generation"], 8);
        assert_eq!(final_auto["ring"]["active_storage"], 3);
        assert_eq!(final_auto["ring"]["standby_storage"], 0);
        assert_eq!(final_auto["phase"], "completed");

        // Verify coordinator peer registry removed retired store-3 cleanly.
        assert!(coordinator.peers().get("store-3").is_none());
        assert_eq!(
            coordinator.peers().get("store-0").unwrap().state,
            PeerState::Active
        );

        // Verify unsafe scale-down below RF3 fails cleanly and records Failed status + last_error.
        let admin_net8 = Network::new(gen8.for_node("admin-0")?, "admin-0".into())?;
        let admin_client8 = Client::new(admin_net8);
        let unsafe_req = ScaleRequest::new(
            ScaleAction::Remove {
                node_ids: vec!["store-2".into()],
                keep_standby: false,
            },
            root.join("unsafe-shrink"),
        );
        let err = coordinator
            .execute_scale(
                &admin_client8,
                &gen8,
                &signing_key,
                unsafe_req,
                Instant::now() + Duration::from_secs(10),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("RF3") || err.to_string().contains("active"),
            "unexpected error: {err:#}"
        );
        let failed = coordinator.status();
        assert_eq!(failed.phase, ReshardPhase::Failed);
        assert!(failed.last_error.is_some());

        // Clean shutdown of background tasks and volume threads.
        drop(guard);
        for w in vol_workers {
            let _ = w.await;
        }
        Ok(())
    }

    #[test]
    fn parse_inline_node_handles_valid_and_invalid_specs() {
        let n = parse_inline_node(
            "id=store-4,zone=us-east-1d,address=10.0.0.5:9104,data_dir=/var/lib/zm/s4,weight=150",
        )
        .unwrap();
        assert_eq!(n.id, "store-4");
        assert_eq!(n.zone, "us-east-1d");
        assert_eq!(n.rpc, "10.0.0.5:9104");
        assert_eq!(n.data_dir, PathBuf::from("/var/lib/zm/s4"));
        assert_eq!(n.weight, 150);
        assert!(!n.standby);

        assert!(parse_inline_node("id=store-4,zone=z0").is_err());
        assert!(parse_inline_node("bad-token-without-equals").is_err());
    }
}
