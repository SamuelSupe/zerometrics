use super::*;
use crate::{
    cluster::{
        metadata::{self, Values},
        wire,
    },
    tenant::auth::Action,
};

impl Volume {
    pub(super) fn schema(&mut self, call: Call) -> Result<Reply> {
        let (tenant, delta) = match call {
            Call::PutMetadata {
                grant,
                order,
                values,
            } => {
                let record = self.handle.view.records.read();
                ensure!(
                    record
                        .get(&grant.tenant)
                        .is_some_and(|r| grant.permits(r, Action::Write))
                        && grant.fresh(super::super::wall_ms())
                        && order.id.bytes() == grant.request
                        && order.received.abs_diff(super::super::wall_ms())
                            <= self.cfg.resources.request_timeout_ms
                                + self.cfg.resources.max_clock_skew_ms,
                    "invalid metadata request"
                );
                (
                    grant.tenant,
                    Some(
                        values
                            .into_iter()
                            .map(|(k, v)| (k, (order, v)))
                            .collect::<Values>(),
                    ),
                )
            }
            Call::Schema { tenant } => (tenant, None),
            Call::MergeSchema { tenant, values } => (tenant, Some(values)),
            _ => bail!("invalid metadata operation"),
        };
        let (version, mut rows) = self.wal.schema(tenant)?;
        let Some(changes) = delta else {
            return Ok(Reply::Schema(Box::new(rows)));
        };
        ensure!(
            self.capture.as_ref().is_none_or(|c| !c.stamp.frozen()),
            "backup fence"
        );
        // Collectors resend the same descriptions with each batch. Persist
        // the new per-family order, but a slot's installation version only
        // changes with its contents. Otherwise every scrape invalidates a
        // spare's verified WAL prefix before its grace period can finish.
        let changed = changes.iter().any(|(key, (order, value))| {
            rows.get(key)
                .is_none_or(|(prior, v)| order > prior && value != v)
        });
        if metadata::merge(&mut rows, changes)? {
            wire::check_metadata(&metadata::plain(&rows))?;
            let next = version
                .checked_add(u64::from(changed))
                .context("metadata generation exhausted")?;
            self.wal.set_schema(tenant, next, &rows)?;
            self.install_schema(tenant, next, &rows)?;
        } else if version != 0 {
            self.install_schema(tenant, version, &rows)?;
        }
        Ok(Reply::Done)
    }
    pub(super) fn install_schema(
        &mut self,
        tenant: TenantId,
        version: u64,
        rows: &Values,
    ) -> Result<()> {
        let values = metadata::plain(rows);
        ensure!(
            matches!(
                self.apply_patch(Patch::Metadata {
                    tenant,
                    version,
                    values
                })?,
                Reply::Done
            ),
            "metadata installation failed"
        );
        // Readers keep seeing the last complete dictionary while the next
        // batch is in fdatasync or waiting for a group commit.
        self.handle
            .view
            .descriptions
            .write()
            .insert(tenant, Arc::new(rows.clone()));
        Ok(())
    }
}
