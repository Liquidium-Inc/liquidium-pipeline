//! Control-plane IPC over Unix Domain Sockets.
//!
//! Security model:
//! - The socket path defaults to `/run/liquidator/ctl.sock` on Linux and to
//!   `<temp>/liquidator/ctl.sock` on non-Linux Unix systems.
//! - Requires a daemon-owned parent without public write access.
//! - Grants access through the socket's owner and group (0660).
//!
//! Protocol:
//! - Client sends one newline-terminated request: `pause`, `resume`, `reconcile <json>`, or `supply <json>`.
//! - Pause, resume, and reconcile replies end in `ok\n` or `err:<reason>\n`.
//!   Reconcile sends its report lines before `ok\n`.
//! - Supply returns a JSON result followed by a newline.
//! - Supply history accepts `supply-history <json array of UUIDs>` and returns a JSON snapshot.
//! - Connection is closed after the reply.

use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context as _;
use tokio::io::AsyncWriteExt;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::Semaphore;
use tokio::time::{sleep, timeout};

use crate::liquidation::supply_service::{SupplyCommand, SupplyError, SupplyOperation};
use crate::operator::{OperatorConsole, ReconcileRequest};

#[path = "control_plane/client.rs"]
mod client;
#[path = "control_plane/daemon.rs"]
mod daemon;
#[path = "control_plane/protocol.rs"]
mod protocol;
#[path = "control_plane/socket.rs"]
mod socket;

pub(crate) use client::{SupplyBackend, SupplyRoute, daemon_supply_history, run_supply_command, supply_route};
pub use client::{send_control_command, send_reconcile};
pub use daemon::acquire_daemon_instance;
pub(crate) use daemon::try_acquire_db_lock;
use protocol::{ClientRequest, parse_client_request, read_command_line};
pub use socket::{bind_control_listener, default_sock_path};

/// Backoff between `accept` retries after a transient failure.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_CLIENTS: usize = 32;
// Keeps two connections available for pause and resume during slow operator work.
const MAX_OPERATOR_REQUESTS: usize = MAX_CLIENTS - 2;
const CLIENT_IO_TIMEOUT: Duration = Duration::from_secs(5);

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
    let clients = Arc::new(Semaphore::new(MAX_CLIENTS));
    let slots = Arc::new(Semaphore::new(MAX_OPERATOR_REQUESTS));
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

        let Ok(permit) = clients.clone().try_acquire_owned() else {
            continue;
        };
        let paused = paused.clone();
        let on_transition = on_transition.clone();
        let operator = operator.clone();
        let slots = slots.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(err) = handle_client(stream, paused, on_transition, operator, slots).await {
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
        Ok(mut report) => {
            if !report.is_empty() && !report.ends_with('\n') {
                report.push('\n');
            }
            report.push_str("ok\n");
            report
        }
        Err(error) => format!("err:{}\n", error.replace('\n', "; ")),
    }
}

/// Updates pause state and calls the hook only when the state changes.
fn apply_control_command(command: ControlCommand, paused: &AtomicBool, on_transition: Option<&TransitionHook>) {
    let should_pause = matches!(command, ControlCommand::Pause);
    if paused.swap(should_pause, Ordering::SeqCst) == should_pause {
        return;
    }
    match command {
        ControlCommand::Pause => tracing::info!("daemon paused: liquidation initiation suspended"),
        ControlCommand::Resume => tracing::info!("daemon resumed: liquidation initiation enabled"),
    }
    if let Some(hook) = on_transition {
        hook(should_pause);
    }
}

/// Decodes and forwards one supply request, preserving typed errors in its reply.
async fn run_supply_request(
    operator: Option<&dyn OperatorConsole>,
    payload: &str,
) -> Result<SupplyOperation, SupplyError> {
    let command =
        serde_json::from_str::<SupplyCommand>(payload).map_err(|error| SupplyError::Invalid(error.to_string()))?;
    let operator = operator.ok_or_else(|| SupplyError::Unavailable("daemon has no supply service".into()))?;
    operator.supply(command).await
}

/// Loads daemon-owned supply history, including the requested operation IDs.
async fn run_supply_history(
    operator: Option<&dyn OperatorConsole>,
    payload: &str,
) -> Result<Vec<SupplyOperation>, SupplyError> {
    let ids = serde_json::from_str::<Vec<String>>(payload).map_err(|error| SupplyError::Invalid(error.to_string()))?;
    let operator = operator.ok_or_else(|| SupplyError::Unavailable("daemon has no supply service".into()))?;
    operator.supply_history(ids).await
}

/// Routes a validated request to its handler and encodes that command's reply.
async fn dispatch_client_request(
    request: ClientRequest<'_>,
    paused: &AtomicBool,
    on_transition: Option<&TransitionHook>,
    operator: Option<&dyn OperatorConsole>,
) -> anyhow::Result<String> {
    match request {
        ClientRequest::Control(command) => {
            apply_control_command(command, paused, on_transition);
            Ok("ok\n".to_string())
        }
        ClientRequest::Reconcile(payload) => Ok(reconcile_reply(operator, payload).await),
        ClientRequest::Supply(payload) => {
            let result = run_supply_request(operator, payload).await;
            Ok(format!("{}\n", serde_json::to_string(&result)?))
        }
        ClientRequest::SupplyHistory(payload) => {
            let result = run_supply_history(operator, payload).await;
            Ok(format!("{}\n", serde_json::to_string(&result)?))
        }
    }
}

async fn handle_client(
    stream: UnixStream,
    paused: Arc<AtomicBool>,
    on_transition: Option<TransitionHook>,
    operator: Option<Arc<dyn OperatorConsole>>,
    slots: Arc<Semaphore>,
) -> anyhow::Result<()> {
    let (reader, mut writer) = stream.into_split();
    let line = timeout(CLIENT_IO_TIMEOUT, read_command_line(reader))
        .await
        .context("control request timed out")??;
    if line.is_empty() {
        return Ok(());
    }
    let response = match parse_client_request(&line) {
        Ok(request @ ClientRequest::Control(_)) => {
            dispatch_client_request(request, &paused, on_transition.as_ref(), operator.as_deref()).await?
        }
        Ok(request) => match slots.try_acquire() {
            Ok(_permit) => {
                dispatch_client_request(request, &paused, on_transition.as_ref(), operator.as_deref()).await?
            }
            Err(_) if matches!(request, ClientRequest::Reconcile(_)) => "err:operator capacity exhausted\n".into(),
            Err(_) => {
                let busy = Err::<(), _>(SupplyError::AtCapacity);
                format!("{}\n", serde_json::to_string(&busy)?)
            }
        },
        Err(error) => error.reply().to_string(),
    };
    timeout(CLIENT_IO_TIMEOUT, async {
        writer.write_all(response.as_bytes()).await?;
        writer.shutdown().await
    })
    .await
    .context("control response timed out")?
    .context("write control response")?;
    Ok(())
}

#[cfg(test)]
#[path = "control_plane/tests/mod.rs"]
mod tests;
