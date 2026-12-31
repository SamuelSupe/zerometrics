//! Scratch files can outlive a killed exporter. Gate directory creation and
//! reclamation with a short directory lock, then keep only the individual
//! stage locked. Another gateway may be building a backup on this volume.
use super::*;
use fs2::FileExt;

pub struct Stage {
    temp: TempDir,
    _lease: File,
}
impl Stage {
    fn prefix(tenant: TenantId) -> String {
        format!(".zm-transfer-v3-{tenant}-")
    }
    pub(super) fn matches(name: &std::ffi::OsStr, tenant: TenantId) -> bool {
        name.to_str()
            .and_then(|s| s.strip_prefix(&Self::prefix(tenant)))
            .is_some_and(|s| s.len() == 16 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
    }
    fn lock_and_sweep(root: &Path, tenant: TenantId) -> Result<File> {
        let guard = File::open(root)?;
        guard.lock_exclusive()?;
        for item in fs::read_dir(root)? {
            let item = item?;
            if !Self::matches(&item.file_name(), tenant) {
                continue;
            }
            let path = item.path();
            let result = (|| -> Result<()> {
                ensure!(
                    path.symlink_metadata()?.is_dir(),
                    "unexpected transfer stage"
                );
                let lease = File::open(&path)?;
                match lease.try_lock_exclusive() {
                    Ok(()) => fs::remove_dir_all(&path)?,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => (),
                    Err(e) => return Err(e.into()),
                }
                Ok(())
            })();
            // The owner can rename its completed bundle or unlink a failed
            // stage while the directory is being enumerated.
            if !matches!(&result, Err(e) if e.downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound))
            {
                result?;
            }
        }
        Ok(guard)
    }
    pub fn sweep(root: &Path, tenant: TenantId) -> Result<()> {
        if root.try_exists()? {
            Self::lock_and_sweep(root, tenant)?;
            journal::sync_dir(root)?;
        }
        Ok(())
    }
    pub fn begin(root: &Path, tenant: TenantId) -> Result<Self> {
        fs::create_dir_all(root)?;
        let _guard = Self::lock_and_sweep(root, tenant)?;
        let temp = tempfile::Builder::new()
            .prefix(&Self::prefix(tenant))
            .rand_bytes(16)
            .tempdir_in(root)?;
        let lease = File::open(temp.path())?;
        lease.lock_exclusive()?;
        Ok(Self {
            temp,
            _lease: lease,
        })
    }
    pub fn path(&self) -> &Path {
        self.temp.path()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sweep_excludes_active_jobs_other_tenants_and_published_bundles() -> Result<()> {
        let root = tempfile::tempdir()?;
        let a: TenantId = "10".parse().unwrap();
        let b: TenantId = "101".parse().unwrap();
        let active = Stage::begin(root.path(), a)?;
        let stage = Stage::begin(root.path(), a)?;
        let foreign = Stage::begin(root.path(), b)?;
        let abandoned = stage.temp.keep();
        drop(stage._lease);
        let other = foreign.temp.keep();
        drop(foreign._lease);
        assert!(Bundle::retained(root.path(), a)?);
        let published = root.path().join("independent");
        fs::create_dir(&published)?;
        Stage::sweep(root.path(), a)?;
        assert!(active.path().exists() && other.exists() && published.exists());
        assert!(!abandoned.exists());
        drop(active);
        assert!(!Bundle::retained(root.path(), a)?);
        assert!(Bundle::retained(root.path(), b)?);
        Ok(())
    }
}
