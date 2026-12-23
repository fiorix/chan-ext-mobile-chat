//! Creation of a bridge's data directory and the lock that keeps a second
//! process off it.

use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use fs2::FileExt;

/// The exclusive lock on a bridge's data directory, released on drop.
#[derive(Debug)]
pub struct RootLock(fs::File);

impl RootLock {
    /// Create `root` at mode 0700, refusing a symlink, and take the exclusive
    /// lock on its `lock` file without waiting. `None` when another holder has
    /// it. `name` is the transport's name, for error text.
    pub fn acquire(root: &Path, name: &str) -> Result<Option<Self>> {
        create_private_dir(root, &format!("{name} bridge directory"))?;
        let path = root.join("lock");
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("opening {}", path.display()))?;
        match lock.try_lock_exclusive() {
            Ok(()) => Ok(Some(RootLock(lock))),
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Err(error).context(format!("locking the {name} bridge lock file")),
        }
    }
}

impl Drop for RootLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Create `path` at mode 0700, refusing a symlink, following `Store::new` in
/// the extension's conversation store. `what` names it in the refusal.
pub(crate) fn create_private_dir(path: &Path, what: &str) -> Result<()> {
    fs::create_dir_all(path).with_context(|| format!("creating {}", path.display()))?;
    if fs::symlink_metadata(path)?.file_type().is_symlink() {
        bail!("{what} cannot be a symlink.");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_lock_has_one_holder_until_it_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("bridge");
        let held = RootLock::acquire(&root, "Test").unwrap();
        assert!(held.is_some());
        assert!(RootLock::acquire(&root, "Test").unwrap().is_none());
        drop(held);
        assert!(RootLock::acquire(&root, "Test").unwrap().is_some());
    }
}
