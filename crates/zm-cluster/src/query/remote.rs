//! Pure-Rust Remote Read sharing PromQL's selector, snapshot, and error checks.
use super::*;
use crate::{cluster::select::Reader, storage::object::ColdFailure};
use anyhow::bail;
use bytes::Bytes;
use snap::raw::{Decoder, Encoder, decompress_len};
use tokio::time::Instant;
use zm_promql::{RbacMatcher, RemoteReadStatus as S, execute_remote_read_scoped};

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
    until: Instant,
    cancel: Arc<AtomicBool>,
    profile: Arc<Profile>,
) -> Result<Encoded> {
    read_scoped(input, body, until, cancel, profile, None)
}
pub fn read_scoped(
    input: Input,
    body: &[u8],
    until: Instant,
    cancel: Arc<AtomicBool>,
    profile: Arc<Profile>,
    rbac_scopes: Option<&[Vec<RbacMatcher>]>,
) -> Result<Encoded> {
    let (now, c) = (crate::storage::now_ms(), cancel.clone());
    let src = match input {
        Input::Local(s) => Source::Local(morsel::LocalCatalogView(s)),
        Input::Cluster(g) => Source::Cluster(Box::new(Reader::new(g, until, now, false, c))),
    };
    let ctx = Context::new(src, until.into_std(), cancel, profile);
    let cfg = ctx.snapshot.meta().0;
    let size = decompress_len(body).map_err(|_| Invalid)?;
    let (budget, q) = (cfg.query_memory_mib << 20, &cfg.quotas);
    let cap = budget.min(cfg.max_request_mib << 20).min(32 << 20);
    ensure!(size <= cap, ColdFailure::Quota);
    let req = Decoder::new().decompress_vec(body).map_err(|_| Invalid)?;
    ctx.check()?;
    let max = |v: Option<u64>| v.unwrap_or(u64::MAX);
    let (mr, mp) = (max(q.query_max_range_ms), max(q.query_max_points));
    let (ms, rem) = (cfg.query_max_series as u64, budget - size);
    let status = execute_remote_read_scoped(&ctx, &req, mr, mp, ms, rem, rbac_scopes);
    ctx.check_result().and_then(|()| ctx.check())?;
    let (chunks, frames, bytes) = match status {
        S::Samples(raw) => {
            let b = Encoder::new().compress_vec(&raw)?;
            let n = b.len();
            (false, vec![b.into()], n)
        }
        S::Streamed { frames, bytes } => (true, frames, bytes),
        S::BadRequest => return Err(Invalid.into()),
        S::Quota => return Err(ColdFailure::Quota.into()),
        S::Unavailable => bail!("Remote Read selection unavailable"),
    };
    let ok = bytes <= budget && bytes as u64 <= max(q.query_max_response_bytes);
    ensure!(ok, ColdFailure::Quota);
    Ok(Encoded {
        chunks,
        frames,
        bytes,
    })
}
