//! Apply collector selection *before* hashing, enrolling series or resolving
//! local dictionary IDs. A single Remote Write envelope may contain many
//! groups and ordinary samples with neither replica label.
use super::*;
use crate::{
    cluster::wire::sha256,
    model::{self, Labels},
    tenant::quota::Candidate,
};

impl Inlet {
    pub(in crate::http) async fn ha(&self, mut batch: Batch) -> Result<(Batch, usize), WriteError> {
        // Cluster replicas preserve the physical source. Collapse the
        // logical stream only after all required reader votes are merged.
        let Backend::Local(node) = &self.access.backend else {
            return Ok((batch, 0));
        };
        let ctx = self.context();
        let Some(policy) = &ctx.record.tenant.ha else {
            return Ok((batch, 0));
        };
        let mut indexes = hashbrown::HashMap::new();
        let mut candidates = Vec::<Candidate>::new();
        let mut assignment = Vec::new();
        for points in batch.points.chunk_by(|a, b| a.key == b.key) {
            let key = batch.key_bytes(points[0].key);
            let group = model::label(key, &policy.cluster_label);
            let replica = model::label(key, &policy.replica_label);
            if group.is_empty() || replica.is_empty() {
                assignment.push(None);
                continue;
            }
            let i = *indexes.entry((group, replica)).or_insert_with(|| {
                let index = candidates.len();
                candidates.push(Candidate {
                    group: sha256(group.as_bytes()),
                    replica: sha256(replica.as_bytes()),
                    samples: 0,
                });
                index
            });
            if i >= 65536 {
                return Err(WriteError::TooLarge);
            }
            candidates[i].samples += points.len() as u64;
            assignment.push(Some(i));
        }
        drop(indexes);
        if candidates.is_empty() {
            return Ok((batch, 0));
        }
        let n = candidates.len();
        let elected = node.elect(ctx.grant, candidates).await.map_err(|e| {
            if e == Denied::Quota {
                WriteError::Quota
            } else {
                WriteError::Unavailable(e.to_string())
            }
        })?;
        if elected.len() != n {
            return Err(WriteError::Unavailable(
                "incomplete collector election".into(),
            ));
        }
        let metadata = std::mem::take(&mut batch.metadata);
        let mut out = Batch::default();
        let mut dropped = 0usize;
        let mut accepted = std::collections::BTreeSet::new();
        for (points, source) in batch.points.chunk_by(|a, b| a.key == b.key).zip(assignment) {
            if source.is_some_and(|i| !elected[i]) {
                dropped += points.len();
                continue;
            }
            let key = batch.key_bytes(points[0].key);
            if !metadata.is_empty() {
                accepted.insert(model::label(key, model::NAME));
            }
            let new = if source.is_some() {
                let mut labels = model::labels(key)
                    .filter(|(k, _)| *k != policy.replica_label)
                    .collect::<Labels<'_>>();
                out.key(&mut labels)
            } else {
                out.canonical_key(key)
            }
            .map_err(|_| WriteError::TooLarge)?;
            for p in points {
                out.push(new, batch.sample(p))
                    .map_err(|_| WriteError::TooLarge)?;
            }
        }
        out.metadata = metadata
            .into_iter()
            .filter(|(name, _)| dropped == 0 || accepted.contains(name.as_str()))
            .collect();
        Ok((out, dropped))
    }
}
