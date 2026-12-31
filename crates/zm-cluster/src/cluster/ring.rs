//! Hash tokens never change their series identity. A range is the online
//! unit of placement. Changing its owners is separate from changing its bounds.
use super::config::{Deployment, NodeId, Shard, host_key};
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriteMode {
    Fast,
    #[default]
    Quorum,
    All,
    Async,
}
impl WriteMode {
    pub fn asynchronous(self) -> bool {
        self == Self::Async
    }
    pub fn wal(self) -> crate::config::WalMode {
        if self.asynchronous() {
            crate::config::WalMode::Async
        } else {
            crate::config::WalMode::Sync
        }
    }
    // Required storage completions, including BOTH rings during cutover.
    // Async responds to the client earlier, at bounded queue admission.
    pub fn acks(self) -> usize {
        match self {
            Self::Fast => 1,
            Self::Quorum => 2,
            Self::All | Self::Async => 3,
        }
    }
    // Every completed replication intersects every complete read. Queue
    // admission alone gives no read-after-write guarantee.
    pub fn reads(self) -> usize {
        4 - self.acks()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Range {
    pub start: Shard,
    pub end: Shard,
    pub owners: Vec<NodeId>,
    pub spares: Vec<Spare>,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Spare {
    pub node: NodeId,
    pub replaces: Vec<NodeId>,
}
impl Range {
    /// Every successful W3 includes at least two native owners, even
    /// when two writers observed different failed nodes. Requiring two
    /// native readers intersects all such sets through hint retirement.
    pub fn reads(&self, mode: WriteMode) -> usize {
        mode.reads() + usize::from(!self.spares.is_empty())
    }
    pub fn votes(&self, present: impl Fn(NodeId) -> bool) -> usize {
        let primary = self.owners.iter().filter(|n| present(**n)).count();
        primary
            + usize::from(
                self.spares.iter().any(|s| {
                    primary < 3 && present(s.node) && s.replaces.iter().any(|n| !present(*n))
                }),
            )
    }
    fn possible(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.owners
            .iter()
            .copied()
            .chain(self.spares.iter().map(|s| s.node))
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Ring {
    pub version: u64,
    pub slots: u32,
    pub ranges: Vec<Range>,
    pub active: BTreeSet<NodeId>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Transition {
    pub id: String,
    pub next: Ring,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Route {
    pub ring: Ring,
    pub pending: Option<Transition>,
}
impl Route {
    pub fn ranges(&self, slot: Shard) -> impl Iterator<Item = &Range> {
        std::iter::once(self.ring.range(slot))
            .chain(self.pending.iter().map(move |t| t.next.range(slot)))
    }
    pub fn owners(&self, slot: Shard) -> Vec<NodeId> {
        let mut result = Vec::with_capacity(4);
        for n in self.ranges(slot).flat_map(Range::possible) {
            if !result.contains(&n) {
                result.push(n);
            }
        }
        result
    }
    pub fn primary(&self, slot: Shard, node: NodeId) -> bool {
        self.ranges(slot).any(|r| r.owners.contains(&node))
    }
    pub fn hint(&self, slot: Shard, node: NodeId) -> bool {
        !self.primary(slot, node)
            && self
                .ranges(slot)
                .any(|r| r.spares.iter().any(|s| s.node == node))
    }
    pub fn origins(&self, slot: Shard) -> Vec<NodeId> {
        let mut active = self.ring.owners(slot).to_vec();
        if let Some(t) = &self.pending {
            for &n in t.next.owners(slot) {
                if !active.contains(&n) {
                    active.push(n);
                }
            }
        }
        active
    }
    pub fn nodes(&self) -> BTreeSet<NodeId> {
        let mut ids = self.ring.active.clone();
        if let Some(t) = &self.pending {
            ids.extend(&t.next.active);
        }
        ids
    }
    /// Number of slots for which *any* one storage may disappear
    /// while preserving three synchronous copies on every engaged ring.
    pub fn protected_slots(&self) -> u32 {
        (0..self.ring.slots)
            .filter(|slot| {
                self.ranges(*slot).all(|r| {
                    r.spares.iter().map(|s| s.replaces.len()).sum::<usize>() == r.owners.len()
                })
            })
            .count() as u32
    }
    pub fn revision(&self) -> u64 {
        self.ring.version * 2 + u64::from(self.pending.is_some())
    }
    pub fn configured(cfg: &Deployment) -> Result<Self> {
        let target = Ring::initial(cfg)?;
        if cfg.previous.is_empty() {
            return Ok(Self {
                ring: target,
                pending: None,
            });
        }
        ensure!(cfg.generation > 1, "initial route cannot be transitional");
        let old = Ring::weighted(
            cfg,
            &cfg.previous,
            cfg.previous_ranges.unwrap_or(cfg.initial_shards),
        )?;
        ensure!(
            old.ranges != target.ranges || old.active != target.active,
            "empty ownership transition"
        );
        Ok(Self {
            ring: old,
            pending: Some(Transition {
                id: super::snapshot::name(&cfg.digest),
                next: target,
            }),
        })
    }
    pub fn validate(&self, cfg: &Deployment) -> Result<()> {
        ensure!(
            self == &Self::configured(cfg)?,
            "route differs from signed configuration"
        );
        Ok(())
    }
}
impl Ring {
    pub fn initial(cfg: &Deployment) -> Result<Self> {
        let weights = cfg
            .storage
            .iter()
            .filter(|n| !n.standby)
            .map(|n| (n.id.clone(), n.weight))
            .collect();
        Self::weighted(cfg, &weights, cfg.initial_shards)
    }
    fn weighted(cfg: &Deployment, weights: &BTreeMap<String, u32>, ranges: Shard) -> Result<Self> {
        let active = weights
            .iter()
            .map(|(id, w)| {
                ensure!((1..=10000).contains(w), "invalid routing weight");
                Ok(cfg.named(id)?.number())
            })
            .collect::<Result<BTreeSet<_>>>()?;
        ensure!(active.len() >= 3, "RF3 needs three active storage nodes");
        let width = cfg.shard_count / ranges;
        let mut ring = Self {
            version: cfg.generation,
            slots: cfg.shard_count,
            ranges: vec![],
            active,
        };
        for i in 0..ranges {
            let start = i * width;
            let (owners, spares) = placement(cfg, weights, start)?;
            ring.ranges.push(Range {
                start,
                end: start + width,
                owners,
                spares,
            });
        }
        ring.validate(cfg)?;
        Ok(ring)
    }
    pub fn validate(&self, cfg: &Deployment) -> Result<()> {
        ensure!(
            self.slots == cfg.shard_count && (1..=u64::MAX / 2 - 1).contains(&self.version),
            "invalid ring identity"
        );
        for &id in &self.active {
            ensure!(
                cfg.storage.iter().any(|n| n.number() == id),
                "unknown ring member"
            );
        }
        let mut expected = 0;
        for r in &self.ranges {
            ensure!(
                r.start == expected
                    && r.end > r.start
                    && r.end <= self.slots
                    && (r.end - r.start).is_power_of_two()
                    && r.start.is_multiple_of(r.end - r.start),
                "ring gap, overlap or misalignment"
            );
            cfg.validate_placement(&r.owners)?;
            ensure!(
                r.owners.iter().all(|n| self.active.contains(n)),
                "inactive owner"
            );
            let mut assigned = BTreeSet::new();
            for s in &r.spares {
                ensure!(
                    cfg.write_mode == WriteMode::All
                        && self.active.contains(&s.node)
                        && !r.owners.contains(&s.node)
                        && !s.replaces.is_empty(),
                    "unexpected spare"
                );
                for &failed in &s.replaces {
                    ensure!(
                        r.owners.contains(&failed) && assigned.insert(failed),
                        "invalid or ambiguous handoff"
                    );
                    let alt = r
                        .owners
                        .iter()
                        .map(|n| if *n == failed { s.node } else { *n })
                        .collect::<Vec<_>>();
                    cfg.validate_placement(&alt)?;
                }
            }
            expected = r.end;
        }
        ensure!(expected == self.slots, "incomplete ring");
        Ok(())
    }
    pub fn owners(&self, s: Shard) -> &[NodeId] {
        &self.range(s).owners
    }
    pub fn range(&self, s: Shard) -> &Range {
        &self.ranges[self.ranges.partition_point(|r| r.end <= s)]
    }
    pub fn reads(&self, mode: WriteMode) -> usize {
        mode.reads() + usize::from(self.ranges.iter().any(|r| !r.spares.is_empty()))
    }
}
// Keep the hash and identity as deterministic tie breakers. The rank
// batches retain the full fixed-point mantissa on both architectures.
fn placement(
    cfg: &Deployment,
    weights: &BTreeMap<String, u32>,
    start: u32,
) -> Result<(Vec<NodeId>, Vec<Spare>)> {
    let mut nodes = cfg
        .storage
        .iter()
        .filter(|n| weights.contains_key(&n.id))
        .collect::<Vec<_>>();
    let hashes = nodes
        .iter()
        .map(|n| xxhash_rust::xxh3::xxh3_64_with_seed(&start.to_le_bytes(), n.number()))
        .collect::<smallvec::SmallVec<[_; 16]>>();
    let mut ranks = smallvec::SmallVec::<[u64; 16]>::new();
    ranks.resize(nodes.len(), 0);
    crate::kernel::distributed::rendezvous(&hashes, &mut ranks);
    let mut scored = nodes
        .iter()
        .enumerate()
        .map(|(i, n)| {
            (
                (
                    (ranks[i] << 16) / u64::from(weights[&n.id]),
                    std::cmp::Reverse(hashes[i]),
                    n.number(),
                ),
                *n,
            )
        })
        .collect::<smallvec::SmallVec<[_; 16]>>();
    scored.sort_unstable_by_key(|v| v.0);
    for (dest, (_, n)) in nodes.iter_mut().zip(scored) {
        *dest = n;
    }
    let complete = |owners: Vec<NodeId>| {
        let mut spares = Vec::new();
        if cfg.write_mode == WriteMode::All && nodes.len() > 3 {
            // In three zones a single fourth placement cannot always
            // cover all owners. Choose the highest-ranked legal spare
            // for each failure; a quorum can count at most one of them.
            for &failed in &owners {
                let replacement = nodes.iter().map(|n| n.number()).find(|node| {
                    if owners.contains(node) {
                        return false;
                    }
                    let alt = owners
                        .iter()
                        .map(|v| if *v == failed { *node } else { *v })
                        .collect::<smallvec::SmallVec<[_; 3]>>();
                    cfg.validate_placement(&alt).is_ok()
                });
                if let Some(node) = replacement {
                    if let Some(spare) = spares.iter_mut().find(|s: &&mut Spare| s.node == node) {
                        spare.replaces.push(failed);
                    } else {
                        spares.push(Spare {
                            node,
                            replaces: vec![failed],
                        });
                    }
                }
            }
        }
        Ok((owners, spares))
    };
    let mut selected = Vec::new();
    let mut zones = BTreeSet::new();
    let mut hosts = BTreeSet::new();
    for n in &nodes {
        let host = host_key(&n.rpc);
        if zones.contains(&n.zone) || hosts.contains(&host) {
            continue;
        }
        zones.insert(n.zone.clone());
        hosts.insert(host);
        selected.push(n.number());
        if selected.len() == 3 {
            return complete(selected);
        }
    }
    // A host can be listed in more than one zone. A greedy choice may
    // strand the only host which could supply the third zone.
    for (i, a) in nodes.iter().enumerate() {
        for (j, b) in nodes.iter().enumerate().skip(i + 1) {
            if a.zone == b.zone || host_key(&a.rpc) == host_key(&b.rpc) {
                continue;
            }
            for c in &nodes[j + 1..] {
                let owners = vec![a.number(), b.number(), c.number()];
                if cfg.validate_placement(&owners).is_ok() {
                    return complete(owners);
                }
            }
        }
    }
    bail!("RF3 requires three different hosts and zones")
}
pub type Loads = BTreeMap<NodeId, super::wire::Health>;
