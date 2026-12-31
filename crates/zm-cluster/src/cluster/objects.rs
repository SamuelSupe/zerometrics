//! A packing job may only publish back to its own volume and incarnation.
use super::{
    config::Shard,
    volume::{Job, Request},
    wire::Reply,
};
use crate::storage::object::{Operation, Publisher};
use anyhow::{Result, ensure};
use crossbeam_channel::Sender;
use std::time::Duration;
use tokio::{sync::oneshot, time::Instant};

pub(super) struct Local {
    pub tx: Sender<Request>,
    pub shard: Shard,
    pub incarnation: u64,
}
impl Publisher for Local {
    fn submit(&self, operation: Operation) -> Result<bool> {
        let (reply, rx) = oneshot::channel();
        let until = Instant::now() + Duration::from_secs(10);
        let r = Request {
            job: Job::Archive(self.shard, self.incarnation, Box::new(operation)),
            queued: std::time::Instant::now(),
            until,
            reply,
            _permit: None,
        };
        ensure!(self.tx.try_send(r).is_ok(), "local publication queue full");
        let answer = tokio::runtime::Handle::current()
            .block_on(async { tokio::time::timeout_at(until, rx).await })??;
        match answer {
            Ok(Reply::Done) => Ok(true),
            Ok(Reply::Error(_)) => Ok(false),
            _ => anyhow::bail!("local archive commit unavailable"),
        }
    }
}
