//! Materialize policy history into each signed file. Recovery never has
//! to fetch a chain of prior deployments to locate cold objects.
use super::*;

pub(super) fn revise(old: &Record, mut new: Record, at: i64) -> Result<Record> {
    new.tenant.state = old.tenant.state;
    let boundary = old.tier_boundary(&new, at)?;
    old.revise(new, boundary)
}

pub(super) fn preserve(raw: &mut Value, parent: &Signed) -> Result<()> {
    let prev = parent.cfg.records()?;
    let draft = unpack(raw.clone(), [0; 32])?;
    let next = draft.records()?;
    for row in raw["tenants"].as_array_mut().context("invalid tenants")? {
        let id: TenantId = serde_json::from_value(if let Some(n) = row["id"].as_u64() {
            json!(n.to_string())
        } else {
            row["id"].clone()
        })?;
        let Some(old) = prev.get(&id) else { continue };
        let current = &next[&id];
        let history = if old.delete_after.is_none() && current.delete_after.is_none() {
            revise(old, current.clone(), draft.issued_at * 1000)?
        } else {
            old.clone()
        };
        let mut bindings = BTreeMap::new();
        for (name, stored) in &history.bindings {
            let versions = stored
                .keys()
                .copied()
                .filter(|v| {
                    current.tenant.storage_binding.as_ref() != Some(name)
                        || current.binding_version != *v
                })
                .collect::<Vec<_>>();
            if !versions.is_empty() {
                bindings.insert(name, versions);
            }
        }
        row["binding_history"] = json!(bindings);
        row["tier_since"] = json!(history.tier_since);
    }
    Ok(())
}

pub(super) fn check_bindings(parent: &Signed, next: &Signed) -> Result<()> {
    for n in &parent.cfg.storage {
        let Ok(new) = next.cfg.named(&n.id) else {
            continue;
        };
        if n.object_stores.is_empty() && new.object_stores.is_empty() {
            continue;
        }
        let before = parent.for_node(&n.id)?.records()?;
        let after = next.for_node(&n.id)?.records()?;
        for (id, r) in before {
            let current = after.get(&id).context("missing tenant")?;
            for (name, versions) in &r.bindings {
                for (v, digest) in versions {
                    ensure!(
                        current.bindings.get(name).and_then(|m| m.get(v)) == Some(digest),
                        "cannot relocate a node-local binding version for {}",
                        n.id
                    );
                }
            }
        }
    }
    Ok(())
}
