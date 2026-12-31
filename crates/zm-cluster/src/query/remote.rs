//! Pure-Rust Remote Read using the exact same selector, snapshot, and error checks as PromQL.
use super::*;
use crate::storage::object::ColdFailure;
use anyhow::bail;
use bytes::Bytes;
use zm_promql::{RemoteReadStatus, execute_remote_read};

pub struct Encoded {
    pub chunks: bool,
    pub frames: Vec<Bytes>,
    pub bytes: usize,
}

#[derive(Debug, thiserror::Error)]
#[error("invalid Remote Read request or unsupported response type")]
pub struct Invalid;

pub enum Input {
    Local(Snapshot),
    Cluster(Arc<crate::cluster::Gateway>),
}

pub fn read(
    input: Input,
    body: &[u8],
    until: tokio::time::Instant,
    cancel: Arc<AtomicBool>,
    profile: Arc<Profile>,
) -> Result<Encoded> {
    let source = match input {
        Input::Local(s) => Source::Local(s),
        Input::Cluster(g) => Source::Cluster(Box::new(crate::cluster::select::Reader::new(
            g,
            until,
            crate::storage::now_ms(),
            false,
            cancel.clone(),
        ))),
    };
    let ctx = Context::new(source, until.into_std(), cancel, profile);
    let cfg = ctx.snapshot.config();
    let size = snap::raw::decompress_len(body).map_err(|_| Invalid)?;
    let budget = cfg.query_memory_mib << 20;
    ensure!(
        size <= budget.min(cfg.max_request_mib << 20).min(32 << 20),
        ColdFailure::Quota
    );
    let request = snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|_| Invalid)?;
    let q = &cfg.quotas;
    let output_limit = budget.saturating_sub(size);
    ctx.check()?;

    let status = execute_remote_read(
        &ctx,
        &request,
        q.query_max_range_ms.unwrap_or(u64::MAX),
        q.query_max_points.unwrap_or(u64::MAX),
        cfg.query_max_series as u64,
        output_limit,
    );
    ctx.check_result()?;
    ctx.check()?;

    let (chunks, frames, len) = match status {
        RemoteReadStatus::Samples(raw) => {
            let encoded = snap::raw::Encoder::new().compress_vec(&raw)?;
            let len = encoded.len();
            (false, vec![encoded.into()], len)
        }
        RemoteReadStatus::Streamed { frames, bytes } => (true, frames, bytes),
        RemoteReadStatus::BadRequest => return Err(Invalid.into()),
        RemoteReadStatus::Quota => return Err(ColdFailure::Quota.into()),
        RemoteReadStatus::Unavailable => bail!("Remote Read selection unavailable"),
    };
    ensure!(
        len <= budget
            && q.query_max_response_bytes
                .is_none_or(|limit| len as u64 <= limit),
        ColdFailure::Quota
    );
    Ok(Encoded {
        chunks,
        frames,
        bytes: len,
    })
}
