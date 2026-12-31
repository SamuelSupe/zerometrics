//! All owners still scan their pinned inputs and vote. Only a covering
//! subset has to evaluate and transmit the same float windows. On 4+ node
//! clusters, associative/commutative aggregations (`min`/`max`/`count`/`group`)
//! are partially folded per disjoint slot subset on storage nodes.
use super::{NodeId, Owners, Reader, Scan};
use crate::cluster::{
    config::Shard,
    wire::{
        Ticket, WINDOW_FOLD_INPUTS_VERSION, WINDOW_FOLD_VERSION, WINDOW_INPUTS_VERSION,
        WINDOW_PARTIAL_FOLD_INPUTS_VERSION, WINDOW_PARTIAL_FOLD_VERSION, WINDOW_VERSION,
    },
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Split {
    inputs: BTreeSet<NodeId>,
    partial_eval_slots: Option<BTreeMap<NodeId, BTreeSet<Shard>>>,
    vote: Scan,
    compute: Scan,
}

impl Split {
    pub(super) fn batches<'a>(
        &'a self,
        node: &NodeId,
        held: &[Ticket],
    ) -> Vec<(bool, &'a Scan, Vec<Ticket>)> {
        if let Some(eval_map) = &self.partial_eval_slots {
            let empty = BTreeSet::new();
            let assigned = eval_map.get(node).unwrap_or(&empty);
            let mut eval_t = Vec::new();
            let mut vote_t = Vec::new();
            for t in held {
                if assigned.contains(&t.shard) {
                    eval_t.push(t.clone());
                } else {
                    vote_t.push(t.clone());
                }
            }
            let mut out = Vec::with_capacity(2);
            if !eval_t.is_empty() {
                out.push((true, &self.compute, eval_t));
            }
            if !vote_t.is_empty() {
                out.push((false, &self.vote, vote_t));
            }
            return out;
        }
        let evaluates = !self.inputs.contains(node);
        let scan = if evaluates { &self.compute } else { &self.vote };
        vec![(evaluates, scan, held.to_vec())]
    }
}

impl Reader {
    pub(super) fn window_inputs(&self, owners: &Owners, spec: &Scan) -> Option<Split> {
        let Scan::Window {
            version: WINDOW_VERSION,
            plan,
        } = spec
        else {
            return None;
        };
        if owners.len() < 2 {
            return None;
        }
        // Keep the complete remote readers for metered archive traffic.
        // A lost evaluator would otherwise require a second download.
        let storage = &self.gateway.config.raw_storage;
        if storage.remote()
            && crate::query::window_bounds(plan)?.0
                <= self
                    .now
                    .saturating_sub(storage.evict_after.as_millis() as i64)
        {
            return None;
        }
        let tenant = self.gateway.context.grant.tenant.get();
        let offset = xxhash_rust::xxh3::xxh3_64_with_seed(plan, tenant) as usize % owners.len();
        let shards = self.gateway.client.cfg().shard_count as usize;
        let full = owners.values().all(|tickets| tickets.len() == shards);
        if !full && crate::query::plan_partial_fold_eligible(plan) {
            // Assign every slot to exactly one evaluator node (round-robin
            // starting from plan-hashed offset) and let every other owner of
            // that slot vote with a 32-byte per-slot SHA-256 input digest.
            let mut assigned = vec![false; shards];
            let mut eval_map: BTreeMap<NodeId, BTreeSet<Shard>> = BTreeMap::new();
            let mut any_vote = false;
            let mut any_eval = false;
            for (&id, held) in owners.iter().skip(offset).chain(owners.iter().take(offset)) {
                for t in held {
                    let idx = t.shard as usize;
                    if !assigned[idx] {
                        assigned[idx] = true;
                        eval_map.entry(id).or_default().insert(t.shard);
                        any_eval = true;
                    } else {
                        any_vote = true;
                    }
                }
            }
            if any_eval && any_vote {
                return Some(Split {
                    inputs: BTreeSet::new(),
                    partial_eval_slots: Some(eval_map),
                    vote: Scan::Window {
                        version: WINDOW_PARTIAL_FOLD_INPUTS_VERSION,
                        plan: plan.clone(),
                    },
                    compute: Scan::Window {
                        version: WINDOW_PARTIAL_FOLD_VERSION,
                        plan: plan.clone(),
                    },
                });
            }
        }
        let mut covered = vec![false; shards];
        let mut inputs = BTreeSet::new();
        // Rotate by plan, not by ticket. Repeated queries keep the same
        // evaluator and can reuse independently validated snapshot caches.
        for (&id, held) in owners.iter().skip(offset).chain(owners.iter().take(offset)) {
            if held.iter().all(|t| covered[t.shard as usize]) {
                inputs.insert(id);
            } else {
                for t in held {
                    covered[t.shard as usize] = true;
                }
            }
        }
        (!inputs.is_empty()).then(|| Split {
            inputs,
            partial_eval_slots: None,
            vote: Scan::Window {
                version: if full {
                    WINDOW_FOLD_INPUTS_VERSION
                } else {
                    WINDOW_INPUTS_VERSION
                },
                plan: plan.clone(),
            },
            compute: Scan::Window {
                version: if full {
                    WINDOW_FOLD_VERSION
                } else {
                    WINDOW_VERSION
                },
                plan: plan.clone(),
            },
        })
    }
}
