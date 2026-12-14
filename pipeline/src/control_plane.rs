//! Control-plane IPC over Unix Domain Sockets.
//!
//! Security model:
//! - The socket path defaults to `/run/liquidator/ctl.sock` on Linux and to
//!   `<temp>/liquidator/ctl.sock` on non-Linux Unix systems.
//! - Existing socket files at the configured path are treated as stale and
//!   removed before bind.
//! - On Linux, the socket file is forced to mode `0660`.
//! - Directory mode `0770` is applied best-effort only on dedicated leaf dirs
//!   (`/run/liquidator` and `<temp>/liquidator`), never on global dirs such as
//!   `/run` or `/tmp`.
//!
//! Protocol:
//! - Client sends exactly one line: `pause\n`, `resume\n` or
//!   `reconcile <json ReconcileRequest>\n`.
//! - Server replies with `ok\n` or `err:<reason>\n`. A reconcile reply puts
//!   its report lines before that final line.
//! - Connection is closed after the reply.

use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context as _;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::time::sleep;

use crate::operator::{OperatorConsole, ReconcileRequest};

#[path = "control_plane/client.rs"]
mod client;
#[path = "control_plane/daemon.rs"]
mod daemon;
#[path = "control_plane/protocol.rs"]
mod protocol;
#[path = "control_plane/socket.rs"]
mod socket;

pub use client::{send_control_command, send_reconcile};
pub use daemon::{DaemonInstanceLock, acquire_daemon_instance};
use protocol::{MAX_COMMAND_LEN, RECONCILE_PREFIX};
pub use socket::{bind_control_listener, default_sock_path};

/// Backoff between `accept` retries after a transient failure.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);

/// Consecutive transient `accept` failures tolerated before giving up. At
/// [`ACCEPT_RETRY_DELAY`] this is roughly ten seconds of sustained failure,
/// which no longer looks transient.
const MAX_CONSECUTIVE_ACCEPT_ERRORS: u32 = 100;

type TransitionHook = Arc<dyn Fn(bool) + Send + Sync + 'static>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlCommand {
    Pause,
    Resume,
}

impl ControlCommand {
    fn as_wire(self) -> &'static str {
        match self {
            Self::Pause => "pause\n",
            Self::Resume => "resume\n",
        }
    }
}

pub fn default_log_file_path() -> PathBuf {
    std::env::temp_dir().join("liquidator").join("liquidator.log")
}

pub async fn serve_bound_listener(listener: UnixListener, paused: Arc<AtomicBool>) -> anyhow::Result<()> {
    serve_bound_listener_with_hook(listener, paused, None, None).await
}

/// Serves the control socket until the listener becomes unusable.
///
/// Auditor notes: `accept` can fail for reasons that leave the listener
/// perfectly valid — a client vanishing mid-handshake, or the process hitting
/// its descriptor limit. Propagating those would permanently disable
/// pause/resume for the lifetime of the daemon, so they are retried with a
/// backoff and only a sustained run of failures is treated as fatal.
pub async fn serve_bound_listener_with_hook(
    listener: UnixListener,
    paused: Arc<AtomicBool>,
    on_transition: Option<TransitionHook>,
    operator: Option<Arc<dyn OperatorConsole>>,
) -> anyhow::Result<()> {
    let mut consecutive_errors: u32 = 0;

    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => {
                consecutive_errors = 0;
                stream
            }
            Err(err) if is_transient_accept_error(&err) => {
                consecutive_errors = consecutive_errors.saturating_add(1);
                if consecutive_errors >= MAX_CONSECUTIVE_ACCEPT_ERRORS {
                    return Err(err).with_context(|| {
                        format!("accept control client failed {consecutive_errors} times consecutively")
                    });
                }
                tracing::warn!(
                    consecutive_errors,
                    "accept control client failed transiently; retrying: {err}"
                );
                sleep(ACCEPT_RETRY_DELAY).await;
                continue;
            }
            Err(err) => return Err(err).context("accept control client"),
        };

        let paused = paused.clone();
        let on_transition = on_transition.clone();
        let operator = operator.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_client(stream, paused, on_transition, operator).await {
                tracing::warn!("control client handling failed: {err}");
            }
        });
    }
}

/// Classifies `accept` failures that leave the listener usable.
///
/// `EMFILE`/`ENFILE` have no `ErrorKind` variant and surface as
/// `Uncategorized`, so they are matched on errno instead; both values are
/// identical on Linux and macOS.
fn is_transient_accept_error(err: &std::io::Error) -> bool {
    const EMFILE: i32 = 24;
    const ENFILE: i32 = 23;

    matches!(
        err.kind(),
        ErrorKind::ConnectionAborted | ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::OutOfMemory
    ) || matches!(err.raw_os_error(), Some(EMFILE) | Some(ENFILE))
}

#[allow(dead_code)]
pub async fn run_control_server(sock_path: PathBuf, paused: Arc<AtomicBool>) -> anyhow::Result<()> {
    let listener = bind_control_listener(&sock_path)?;
    tracing::info!("control socket ready at {}", sock_path.display());
    serve_bound_listener(listener, paused).await
}

async fn reconcile_reply(operator: Option<&dyn OperatorConsole>, request: &str) -> String {
    let Some(operator) = operator else {
        return "err:this daemon serves no reconcile requests\n".to_string();
    };
    let outcome = match serde_json::from_str::<ReconcileRequest>(request) {
        Ok(request) => operator.reconcile(request).await,
        Err(error) => Err(format!("invalid reconcile request: {error}")),
    };
    match outcome {
        Ok(report) => format!("{report}ok\n"),
        Err(error) => format!("err:{}\n", error.replace('\n', "; ")),
    }
}

async fn handle_client(
    stream: UnixStream,
    paused: Arc<AtomicBool>,
    on_transition: Option<TransitionHook>,
    operator: Option<Arc<dyn OperatorConsole>>,
) -> anyhow::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut line = String::new();
    let reader = BufReader::new(read_half);
    let mut limited = reader.take((MAX_COMMAND_LEN + 1) as u64);
    let bytes = limited.read_line(&mut line).await.context("read control command")?;

    let response = if bytes == 0 {
        "err:empty\n".to_string()
    } else if bytes > MAX_COMMAND_LEN || !line.ends_with('\n') {
        "err:invalid command\n".to_string()
    } else if let Some(request) = line.trim().strip_prefix(RECONCILE_PREFIX) {
        // Receipts are case sensitive, so the request is not lowercased.
        reconcile_reply(operator.as_deref(), request).await
    } else {
        let normalized = line.trim().to_ascii_lowercase();
        if normalized.is_empty() {
            "err:empty\n".to_string()
        } else {
            match normalized.as_str() {
                "pause" => {
                    let was_paused = paused.swap(true, Ordering::SeqCst);
                    if !was_paused {
                        tracing::info!("daemon paused: liquidation initiation suspended");
                        if let Some(cb) = &on_transition {
                            cb(true);
                        }
                    }
                    "ok\n".to_string()
                }
                "resume" => {
                    let was_paused = paused.swap(false, Ordering::SeqCst);
                    if was_paused {
                        tracing::info!("daemon resumed: liquidation initiation enabled");
                        if let Some(cb) = &on_transition {
                            cb(false);
                        }
                    }
                    "ok\n".to_string()
                }
                _ => "err:invalid command\n".to_string(),
            }
        }
    };

    write_half
        .write_all(response.as_bytes())
        .await
        .context("write control response")?;
    write_half.shutdown().await.context("shutdown control stream")?;
    Ok(())
}

#[cfg(test)]
#[path = "control_plane/tests/mod.rs"]
mod tests;
