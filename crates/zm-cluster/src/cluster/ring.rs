//! Hash tokens never change their series identity. Ranges are the online unit of placement.
use super::config::{Deployment, Node, NodeId, Shard, host_key};
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use smallvec::{SmallVec, smallvec};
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
    pub fn acks(self) -> usize {
        match self {
            Self::Fast => 1,
            Self::Quorum => 2,
            Self::All | Self::Async => 3,
        }
    }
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
    pub fn reads(&self, mode: WriteMode) -> usize {
        mode.reads() + usize::from(!self.spares.is_empty())
    }
    pub fn votes(&self, present: impl Fn(NodeId) -> bool) -> usize {
        let p = self.owners.iter().filter(|n| present(**n)).count();
        let handoff = |s: &Spare| present(s.node) && s.replaces.iter().any(|n| !present(*n));
        p + usize::from(p < 3 && self.spares.iter().any(handoff))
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

fn dedup(nodes: impl Iterator<Item = NodeId>) -> Vec<NodeId> {
    let mut out = Vec::with_capacity(4);
    for n in nodes {
        if !out.contains(&n) {
            out.push(n);
        }
    }
    out
}

impl Route {
    pub fn ranges(&self, slot: Shard) -> impl Iterator<Item = &Range> {
        let cur = std::iter::once(self.ring.range(slot));
        cur.chain(self.pending.iter().map(move |t| t.next.range(slot)))
    }
    pub fn owners(&self, slot: Shard) -> Vec<NodeId> {
        dedup(self.ranges(slot).flat_map(Range::possible))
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
        dedup(self.ranges(slot).flat_map(|r| r.owners.iter().copied()))
    }
    pub fn nodes(&self) -> BTreeSet<NodeId> {
        let mut ids = self.ring.active.clone();
        if let Some(t) = &self.pending {
            ids.extend(&t.next.active);
        }
        ids
    }
    pub fn protected_slots(&self) -> u32 {
        let full =
            |r: &Range| r.spares.iter().map(|s| s.replaces.len()).sum::<usize>() == r.owners.len();
        (0..self.ring.slots)
            .filter(|&s| self.ranges(s).all(full))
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
        ensure!(cfg.generation > 1, "initial route transitional");
        let cnt = cfg.previous_ranges.unwrap_or(cfg.initial_shards);
        let old = Ring::weighted(cfg, &cfg.previous, cnt)?;
        let changed = old.ranges != target.ranges || old.active != target.active;
        ensure!(changed, "empty transition");
        let id = super::snapshot::name(&cfg.digest);
        Ok(Self {
            ring: old,
            pending: Some(Transition { id, next: target }),
        })
    }
    pub fn validate(&self, cfg: &Deployment) -> Result<()> {
        ensure!(self == &Self::configured(cfg)?, "route mismatch");
        Ok(())
    }
}

fn replace_ok(cfg: &Deployment, owners: &[NodeId], failed: NodeId, node: NodeId) -> Result<()> {
    let alt: SmallVec<[_; 3]> = owners
        .iter()
        .map(|&n| if n == failed { node } else { n })
        .collect();
    cfg.validate_placement(&alt)
}

impl Ring {
    pub fn initial(cfg: &Deployment) -> Result<Self> {
        let it = cfg.storage.iter().filter(|n| !n.standby);
        let w = it.map(|n| (n.id.clone(), n.weight)).collect();
        Self::weighted(cfg, &w, cfg.initial_shards)
    }
    fn weighted(cfg: &Deployment, weights: &BTreeMap<String, u32>, count: Shard) -> Result<Self> {
        let mut active = BTreeSet::new();
        for (id, w) in weights {
            ensure!((1..=10000).contains(w), "bad weight");
            active.insert(cfg.named(id)?.number());
        }
        ensure!(active.len() >= 3, "need 3 active nodes");
        let (width, mut ranges) = (cfg.shard_count / count, Vec::with_capacity(count as usize));
        for i in 0..count {
            let (start, (owners, spares)) = (i * width, placement(cfg, weights, i * width)?);
            ranges.push(Range {
                start,
                end: start + width,
                owners,
                spares,
            });
        }
        let ring = Self {
            version: cfg.generation,
            slots: cfg.shard_count,
            ranges,
            active,
        };
        ring.validate(cfg)?;
        Ok(ring)
    }
    pub fn validate(&self, cfg: &Deployment) -> Result<()> {
        let ok = self.slots == cfg.shard_count && (1..=u64::MAX / 2 - 1).contains(&self.version);
        let known = self
            .active
            .iter()
            .all(|&id| cfg.storage.iter().any(|n| n.number() == id));
        ensure!(ok && known, "invalid ring");
        let mut exp = 0;
        for r in &self.ranges {
            let w = r.end.saturating_sub(r.start);
            let aligned = r.start == exp
                && w > 0
                && r.end <= self.slots
                && w.is_power_of_two()
                && r.start.is_multiple_of(w);
            ensure!(aligned, "ring misalignment");
            cfg.validate_placement(&r.owners)?;
            let own_ok = r.owners.iter().all(|n| self.active.contains(n));
            ensure!(own_ok, "inactive owner");
            let mut assigned = BTreeSet::new();
            for s in &r.spares {
                let valid = cfg.write_mode == WriteMode::All
                    && self.active.contains(&s.node)
                    && !r.owners.contains(&s.node)
                    && !s.replaces.is_empty();
                ensure!(valid, "unexpected spare");
                for &failed in &s.replaces {
                    let h_ok = r.owners.contains(&failed) && assigned.insert(failed);
                    ensure!(h_ok, "bad handoff");
                    replace_ok(cfg, &r.owners, failed, s.node)?;
                }
            }
            exp = r.end;
        }
        ensure!(exp == self.slots, "incomplete ring");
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
    pub fn replica_counts(&self) -> BTreeMap<NodeId, usize> {
        let mut counts = BTreeMap::new();
        for &n in &self.active {
            counts.insert(n, 0);
        }
        for r in &self.ranges {
            let width = (r.end.saturating_sub(r.start)) as usize;
            for &owner in &r.owners {
                *counts.entry(owner).or_insert(0) += width;
            }
        }
        counts
    }
}

fn replace_ok_nodes(
    ord: &[(&Node, NodeId, String)],
    owners: &[NodeId],
    failed: NodeId,
    node: NodeId,
    min_zones: usize,
) -> bool {
    let mut hosts = BTreeSet::new();
    let mut zones = BTreeSet::new();
    for &n in owners {
        let target = if n == failed { node } else { n };
        let Some(&(meta, _, ref host)) = ord.iter().find(|&&(_, id, _)| id == target) else {
            return false;
        };
        if !hosts.insert(host.as_str()) {
            return false;
        }
        zones.insert(meta.zone.as_str());
    }
    hosts.len() == owners.len() && zones.len() >= min_zones.min(owners.len())
}

fn pick_spares_for(
    ord: &[(&Node, NodeId, String)],
    owners: &[NodeId],
    min_zones: usize,
    write_mode: WriteMode,
) -> Vec<Spare> {
    let mut spares: Vec<Spare> = Vec::new();
    if write_mode != WriteMode::All || ord.len() <= 3 {
        return spares;
    }
    for &failed in owners {
        let can = |&&(_, n, _): &&(&Node, NodeId, String)| {
            !owners.contains(&n) && replace_ok_nodes(ord, owners, failed, n, min_zones)
        };
        if let Some(&(_, node, _)) = ord.iter().find(can) {
            if let Some(sp) = spares.iter_mut().find(|s| s.node == node) {
                sp.replaces.push(failed);
            } else {
                spares.push(Spare {
                    node,
                    replaces: vec![failed],
                });
            }
        }
    }
    spares
}

pub(crate) fn place_nodes(
    nodes: &[&Node],
    weights: &BTreeMap<String, u32>,
    start: u32,
    min_zones: usize,
    write_mode: WriteMode,
) -> Result<(Vec<NodeId>, Vec<Spare>)> {
    ensure!(nodes.len() >= 3, "RF3 needs at least 3 active nodes");
    let avail_zones: BTreeSet<&str> = nodes.iter().map(|n| n.zone.as_str()).collect();
    ensure!(
        avail_zones.len() >= min_zones,
        "RF3 needs at least {min_zones} distinct zones (got {})",
        avail_zones.len()
    );
    let seed = start.to_le_bytes();
    let hash = |n: &&Node| xxhash_rust::xxh3::xxh3_64_with_seed(&seed, n.number());
    let hashes: SmallVec<[_; 16]> = nodes.iter().map(hash).collect();
    let mut ranks: SmallVec<[u64; 16]> = smallvec![0u64; nodes.len()];
    crate::kernel::distributed::rendezvous(&hashes, &mut ranks);
    let mut scored: SmallVec<[_; 16]> = nodes
        .iter()
        .enumerate()
        .map(|(i, &n)| {
            (
                (
                    (ranks[i] << 16) / u64::from(weights[&n.id]),
                    std::cmp::Reverse(hashes[i]),
                    n.number(),
                ),
                n,
            )
        })
        .collect();
    scored.sort_unstable_by_key(|v| v.0);
    let ord: SmallVec<[_; 16]> = scored
        .into_iter()
        .map(|(_, n)| (n, n.number(), host_key(&n.rpc)))
        .collect();
    // Maximize distinct failure domains up to 3 when available, while honoring min_zones.
    let target_zones = avail_zones.len().min(3);
    let floor_zones = min_zones.min(3);
    for want in (floor_zones..=target_zones).rev() {
        for (i, (a, na, ha)) in ord.iter().enumerate() {
            for (j, (b, nb, hb)) in ord.iter().enumerate().skip(i + 1) {
                if ha == hb || (want == 3 && a.zone == b.zone) {
                    continue;
                }
                for (c, nc, hc) in &ord[j + 1..] {
                    if hc == ha || hc == hb {
                        continue;
                    }
                    let distinct_z = if a.zone == b.zone && b.zone == c.zone {
                        1
                    } else if a.zone != b.zone && a.zone != c.zone && b.zone != c.zone {
                        3
                    } else {
                        2
                    };
                    if distinct_z < want {
                        continue;
                    }
                    let owners = vec![*na, *nb, *nc];
                    let spares = pick_spares_for(&ord, &owners, want, write_mode);
                    return Ok((owners, spares));
                }
            }
        }
    }
    bail!("RF3 needs 3 hosts and {min_zones} zones")
}

fn placement(
    cfg: &Deployment,
    weights: &BTreeMap<String, u32>,
    start: u32,
) -> Result<(Vec<NodeId>, Vec<Spare>)> {
    let nodes: Vec<_> = cfg
        .storage
        .iter()
        .filter(|n| weights.contains_key(&n.id))
        .collect();
    let (owners, spares) = place_nodes(
        &nodes,
        weights,
        start,
        cfg.placement.distinct_zones,
        cfg.write_mode,
    )?;
    cfg.validate_placement(&owners)?;
    for sp in &spares {
        for &failed in &sp.replaces {
            replace_ok(cfg, &owners, failed, sp.node)?;
        }
    }
    Ok((owners, spares))
}
pub type Loads = BTreeMap<NodeId, super::wire::Health>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_modes_enforce_quorum_intersection_and_spare_handoff_votes() {
        for mode in [
            WriteMode::Fast,
            WriteMode::Quorum,
            WriteMode::All,
            WriteMode::Async,
        ] {
            assert_eq!(mode.acks() + mode.reads(), 4);
            assert_eq!(mode.asynchronous(), mode == WriteMode::Async);
        }
        let range = Range {
            start: 0,
            end: 4,
            owners: vec![1, 2, 3],
            spares: vec![
                Spare {
                    node: 4,
                    replaces: vec![1, 2],
                },
                Spare {
                    node: 5,
                    replaces: vec![3],
                },
            ],
        };
        assert_eq!(range.reads(WriteMode::All), 2);
        assert_eq!(range.reads(WriteMode::Quorum), 3);
        assert_eq!(range.votes(|n| matches!(n, 1..=5)), 3);
        assert_eq!(range.votes(|n| matches!(n, 2..=4)), 3);
        assert_eq!(range.votes(|n| matches!(n, 1 | 2 | 4)), 2);
        assert_eq!(range.votes(|n| matches!(n, 1 | 2 | 5)), 3);
        assert_eq!(range.votes(|n| matches!(n, 2 | 4 | 5)), 2);
        let ring = Ring {
            version: 2,
            slots: 4,
            ranges: vec![range.clone()],
            active: BTreeSet::from([1, 2, 3, 4, 5]),
        };
        let next = Ring {
            version: 3,
            slots: 4,
            ranges: vec![Range {
                start: 0,
                end: 4,
                owners: vec![2, 3, 4],
                spares: vec![],
            }],
            active: BTreeSet::from([2, 3, 4]),
        };
        let steady = Route {
            ring: ring.clone(),
            pending: None,
        };
        assert_eq!(steady.revision(), 4);
        assert_eq!(steady.protected_slots(), 4);
        assert!(steady.primary(0, 1));
        assert!(!steady.hint(0, 1));
        assert!(steady.hint(0, 4));
        assert_eq!(steady.origins(0), vec![1, 2, 3]);
        let moving = Route {
            ring,
            pending: Some(Transition {
                id: "t".into(),
                next,
            }),
        };
        assert_eq!(moving.revision(), 5);
        assert!(moving.primary(0, 4));
        assert!(!moving.hint(0, 4));
        assert!(moving.hint(0, 5));
        assert_eq!(moving.origins(0), vec![1, 2, 3, 4]);
    }
}
