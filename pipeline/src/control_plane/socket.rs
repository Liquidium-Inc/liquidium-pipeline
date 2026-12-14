use std::fs;
use std::io::ErrorKind;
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
    harden_socket_permissions(sock_path)?;
    Ok(listener)
}

fn prepare_socket_path(sock_path: &Path) -> anyhow::Result<()> {
    if let Some(parent) = sock_path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("create socket dir {}", parent.display()))?;
        maybe_harden_parent_permissions(parent)?;
    }

    if sock_path.exists() {
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileTypeExt;
            use std::os::unix::net::UnixStream as StdUnixStream;

            let meta = fs::symlink_metadata(sock_path)
                .with_context(|| format!("inspect existing control socket path {}", sock_path.display()))?;
            if !meta.file_type().is_socket() {
                bail!(
                    "control socket path is occupied by non-socket file: {}",
                    sock_path.display()
                );
            }

            match StdUnixStream::connect(sock_path) {
                Ok(_) => {
                    bail!(
                        "control socket already in use at {} (another daemon may already be running)",
                        sock_path.display()
                    );
                }
                Err(err) if is_stale_socket_connect_error(&err) => match fs::remove_file(sock_path) {
                    Ok(_) => {}
                    Err(remove_err) if remove_err.kind() == ErrorKind::NotFound => {}
                    Err(remove_err) => {
                        return Err(remove_err)
                            .with_context(|| format!("remove stale control socket {}", sock_path.display()));
                    }
                },
                Err(err) => {
                    return Err(err).with_context(|| format!("probe existing control socket {}", sock_path.display()));
                }
            }
        }
    }

    if sock_path.exists() {
        bail!("control socket path is occupied: {}", sock_path.display());
    }

    Ok(())
}

#[cfg(unix)]
fn is_stale_socket_connect_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset | ErrorKind::NotConnected | ErrorKind::TimedOut
    )
}

#[cfg(target_os = "linux")]
fn maybe_harden_parent_permissions(parent: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let temp_leaf = std::env::temp_dir().join("liquidator");
    let should_harden = parent == Path::new("/run/liquidator") || parent == temp_leaf.as_path();
    if should_harden && let Err(err) = fs::set_permissions(parent, fs::Permissions::from_mode(0o770)) {
        tracing::warn!("failed to chmod 0770 {}: {}", parent.display(), err);
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn maybe_harden_parent_permissions(parent: &Path) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let temp_leaf = std::env::temp_dir().join("liquidator");
        if parent == temp_leaf.as_path()
            && let Err(err) = fs::set_permissions(parent, fs::Permissions::from_mode(0o770))
        {
            tracing::warn!("failed to chmod 0770 {}: {}", parent.display(), err);
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn harden_socket_permissions(sock_path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::set_permissions(sock_path, fs::Permissions::from_mode(0o660))
        .with_context(|| format!("chmod 0660 {}", sock_path.display()))?;
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn harden_socket_permissions(_sock_path: &Path) -> anyhow::Result<()> {
    Ok(())
}

