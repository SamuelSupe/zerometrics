//! Admission checks run before proposing a write. Local free space must
//! never affect the outcome of an already committed state-machine command.
use super::{WriteError, now_ms};
use std::{
    path::Path,
    sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed},
};

#[derive(Default)]
pub struct Space {
    checked: AtomicI64,
    free: AtomicU64,
}
impl Space {
    pub fn check(&self, path: &Path, reserve_mib: usize, bytes: u64) -> Result<(), WriteError> {
        if reserve_mib == 0 {
            return Ok(());
        }
        let now = now_ms();
        if now.saturating_sub(self.checked.load(Relaxed)) >= 250 {
            let free = fs2::available_space(path)
                .map_err(|_| WriteError::Unavailable("node disk accounting failed".into()))?;
            self.free.store(free, Relaxed);
            self.checked.store(now, Relaxed);
        }
        let minimum = (reserve_mib as u64).saturating_mul(1 << 20);
        if self
            .free
            .try_update(Relaxed, Relaxed, |free| {
                free.checked_sub(bytes).filter(|&n| n >= minimum)
            })
            .is_err()
        {
            return Err(WriteError::Unavailable("node disk reserve reached".into()));
        }
        Ok(())
    }
}
pub fn local_bytes(dir: &Path) -> std::io::Result<u64> {
    let mut size = 0u64;
    if !dir.try_exists()? {
        return Ok(0);
    }
    for f in std::fs::read_dir(dir)? {
        let item = f?;
        match item.metadata() {
            Ok(meta) if meta.is_file() => size = size.saturating_add(meta.len()),
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
    }
    Ok(size)
}
pub fn tenant_space(path: &Path, limit: Option<u64>, bytes: u64) -> Result<(), WriteError> {
    if let Some(allowed) = limit {
        let size = local_bytes(path)
            .map_err(|_| WriteError::Unavailable("tenant disk accounting failed".into()))?;
        if size.saturating_add(bytes) > allowed {
            return Err(WriteError::Quota);
        }
    }
    Ok(())
}
