use std::ffi::OsString;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};

use anyhow::Context as _;
use tokio::net::UnixListener;

use super::socket::bind_control_listener;

/// Process-lifetime ownership of the pipeline database.
///
/// The lock file remains on disk after shutdown, but the OS lock itself is
/// released automatically when the process exits, including after a crash.
/// Keeping the file handle alive is what keeps this daemon authoritative.
#[derive(Debug)]
pub struct DaemonInstanceLock {
    _file: File,
    path: PathBuf,
}

impl DaemonInstanceLock {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// Claims exclusive ownership of the pipeline database and control socket.
///
/// This must run before opening SQLite or recovering
/// `Submitting` intents. The database-scoped lock prevents a second daemon
/// from bypassing exclusivity with a different `--sock-path`; the pre-bound
/// socket additionally prevents an older daemon using the same control path
/// from overlapping startup.
pub fn acquire_daemon_instance(
    db_path: &Path,
    sock_path: &Path,
) -> anyhow::Result<(DaemonInstanceLock, UnixListener)> {
    let instance_lock = acquire_db_lock(db_path)?;
    let listener = bind_control_listener(sock_path)
        .with_context(|| format!("claim daemon control socket at {}", sock_path.display()))?;
    Ok((instance_lock, listener))
}

pub(super) fn acquire_db_lock(db_path: &Path) -> anyhow::Result<DaemonInstanceLock> {
    try_acquire_db_lock(db_path)?.ok_or_else(|| {
        anyhow::anyhow!(
            "another liquidation daemon is already using database {}",
            db_path.display()
        )
    })
}

/// Returns the database lease, or None while a daemon or another standalone operation owns it.
pub(crate) fn try_acquire_db_lock(db_path: &Path) -> anyhow::Result<Option<DaemonInstanceLock>> {
    let lock_path = daemon_lock_path(db_path)?;
    let mut options = OpenOptions::new();
    options.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }

    let file = options
        .open(&lock_path)
        .with_context(|| format!("open daemon lock file {}", lock_path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(DaemonInstanceLock {
            _file: file,
            path: lock_path,
        })),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(error)) => {
            Err(error).with_context(|| format!("lock daemon instance at {}", lock_path.display()))
        }
    }
}

fn daemon_lock_path(db_path: &Path) -> anyhow::Result<PathBuf> {
    let canonical_target = if db_path.exists() {
        db_path
            .canonicalize()
            .with_context(|| format!("canonicalize database {}", db_path.display()))?
    } else {
        let parent = db_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent).with_context(|| format!("create database directory {}", parent.display()))?;
        let canonical_parent = parent
            .canonicalize()
            .with_context(|| format!("canonicalize database directory {}", parent.display()))?;
        let file_name = db_path.file_name().ok_or_else(|| {
            anyhow::anyhow!(
                "pipeline database path has no file name: {}",
                db_path.display()
            )
        })?;
        canonical_parent.join(file_name)
    };

    let mut lock_name = OsString::from(canonical_target.as_os_str());
    lock_name.push(".daemon.lock");
    Ok(PathBuf::from(lock_name))
}

