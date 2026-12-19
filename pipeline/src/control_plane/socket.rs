use std::ffi::CString;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, bail};
use tokio::net::UnixListener;

pub fn default_sock_path() -> PathBuf {
    #[cfg(target_os = "linux")]
    {
        PathBuf::from("/run/liquidator/ctl.sock")
    }
    #[cfg(not(target_os = "linux"))]
    {
        std::env::temp_dir().join("liquidator").join("ctl.sock")
    }
}

pub fn bind_control_listener(sock_path: &Path) -> anyhow::Result<UnixListener> {
    prepare_socket_path(sock_path)?;
    let listener = match UnixListener::bind(sock_path) {
        Ok(listener) => listener,
        Err(err) if err.kind() == ErrorKind::AddrInUse => {
            bail!(
                "bind control socket {} failed: address already in use (another daemon may already be running)",
                sock_path.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| format!("bind control socket {}", sock_path.display()));
        }
    };
    set_mode(sock_path, 0o660)?;
    Ok(listener)
}

/// Sets permissions without following a replacement symlink.
fn set_mode(path: &Path, mode: libc::mode_t) -> anyhow::Result<()> {
    let name = CString::new(path.as_os_str().as_bytes())?;
    // Keeps the nul-terminated path alive for the syscall.
    if unsafe { libc::fchmodat(libc::AT_FDCWD, name.as_ptr(), mode, libc::AT_SYMLINK_NOFOLLOW) } != 0 {
        return Err(std::io::Error::last_os_error()).with_context(|| format!("chmod {mode:o} {}", path.display()));
    }
    Ok(())
}

/// Checks each ancestor before creating a missing directory below it.
fn prepare_directory(parent: &Path, uid: u32) -> anyhow::Result<()> {
    let mut path = PathBuf::new();
    for component in parent.components() {
        path.push(component);
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                fs::DirBuilder::new().mode(0o770).create(&path)?;
                set_mode(&path, 0o770)?;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        // Allows macOS system aliases used by temporary directories.
        #[cfg(target_os = "macos")]
        if path != parent
            && meta.uid() == 0
            && meta.is_symlink()
            && (path == Path::new("/var") || path == Path::new("/tmp"))
        {
            continue;
        }
        let public_write = meta.mode() & 0o002 != 0;
        let unsafe_ancestor = (public_write && meta.mode() & 0o1000 == 0) || (meta.uid() != 0 && meta.uid() != uid);
        if !meta.is_dir() || unsafe_ancestor || (path == parent && (meta.uid() != uid || public_write)) {
            bail!("unsafe control socket directory: {}", path.display());
        }
    }
    Ok(())
}

fn prepare_socket_path(sock_path: &Path) -> anyhow::Result<()> {
    let parent = sock_path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    // Reads the effective user ID without accessing caller memory.
    let uid = unsafe { libc::geteuid() };
    prepare_directory(parent, uid).with_context(|| format!("prepare socket dir {}", parent.display()))?;

    let meta = match fs::symlink_metadata(sock_path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err).with_context(|| format!("inspect control socket {}", sock_path.display())),
    };
    if !meta.file_type().is_socket() || meta.uid() != uid {
        bail!("control socket path is occupied: {}", sock_path.display());
    }

    match StdUnixStream::connect(sock_path) {
        Ok(_) => bail!("control socket already in use at {}", sock_path.display()),
        Err(err) if err.kind() == ErrorKind::ConnectionRefused => {
            fs::remove_file(sock_path).with_context(|| format!("remove stale control socket {}", sock_path.display()))
        }
        Err(err) => Err(err).with_context(|| format!("probe existing control socket {}", sock_path.display())),
    }
}
