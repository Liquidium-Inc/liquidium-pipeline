use std::{collections::HashSet, io::ErrorKind, path::Path, sync::Arc, time::Duration};

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::{
    context::PipelineContext,
    liquidation::supply_service::{SupplyCommand, SupplyError, SupplyOperation, SupplyOperations},
    operator::ReconcileRequest,
    persistance::sqlite::SqliteWalStore,
};

use super::ControlCommand;
use super::daemon::{DaemonInstanceLock, try_acquire_db_lock};
use super::protocol::{MAX_COMMAND_LEN, RECONCILE_PREFIX, SUPPLY_HISTORY_PREFIX, SUPPLY_PREFIX};

const SUPPLY_SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
const SUPPLY_HISTORY_IDS_PER_REQUEST: usize = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SupplyBackend {
    Daemon,
    Standalone,
}

pub(crate) enum SupplyRoute {
    Daemon,
    Standalone(DaemonInstanceLock),
    LocalBusy,
}

impl SupplyRoute {
    /// Returns the local lease or reports contention before a command can be submitted.
    pub(super) fn local_lease(self, socket: &Path) -> Result<DaemonInstanceLock, SupplyError> {
        match self {
            Self::Standalone(lease) => Ok(lease),
            Self::LocalBusy => Err(SupplyError::AtCapacity),
            Self::Daemon => Err(SupplyError::Unavailable(format!(
                "database lease unavailable and no daemon at {}",
                socket.display()
            ))),
        }
    }
}

/// Sends a supply request without interpreting a lost reply as a refused operation.
pub(super) async fn send_supply(stream: UnixStream, command: &SupplyCommand) -> Result<SupplyOperation, SupplyError> {
    let body = serde_json::to_string(command).map_err(|e| SupplyError::Invalid(e.to_string()))?;
    let line = format!("{SUPPLY_PREFIX}{body}\n");
    if line.len() > MAX_COMMAND_LEN {
        return Err(SupplyError::Invalid("supply request is too long".into()));
    }
    let reply = exchange_on(stream, &line).await.map_err(SupplyError::Unavailable)?;
    serde_json::from_str(&reply).map_err(|e| SupplyError::Unavailable(format!("unreadable supply reply: {e}")))?
}

/// Sends one reconcile request to the daemon and returns its report.
pub async fn send_reconcile(sock_path: &Path, request: &ReconcileRequest) -> Result<String, String> {
    let line = format!(
        "{RECONCILE_PREFIX}{}\n",
        serde_json::to_string(request).map_err(|e| format!("encode reconcile request: {e}"))?
    );
    if line.len() > MAX_COMMAND_LEN {
        return Err(format!("reconcile request is longer than {MAX_COMMAND_LEN} bytes"));
    }
    let reply = exchange(sock_path, &line).await?;
    let reply = reply.trim_end_matches('\n');
    let (report, last) = reply.rsplit_once('\n').unwrap_or(("", reply));
    match last.strip_prefix("err:") {
        Some(error) => Err(error.to_string()),
        None if last == "ok" => Ok(report.to_string()),
        None => Err(format!("unexpected reply from control server: {last}")),
    }
}

pub async fn send_control_command(sock_path: &Path, cmd: ControlCommand) -> Result<(), String> {
    let reply = exchange(sock_path, cmd.as_wire()).await?;
    if reply.trim() == "ok" {
        Ok(())
    } else {
        Err(reply.trim().to_string())
    }
}

/// Sends one request line and returns the whole reply. The server closes the
/// stream after it replies.
async fn exchange(sock_path: &Path, line: &str) -> Result<String, String> {
    let stream = UnixStream::connect(sock_path)
        .await
        .map_err(|e| format!("connect {} failed: {e}", sock_path.display()))?;
    exchange_on(stream, line).await
}

async fn exchange_on(mut stream: UnixStream, line: &str) -> Result<String, String> {
    stream
        .write_all(line.as_bytes())
        .await
        .map_err(|e| format!("send command failed: {e}"))?;
    stream.flush().await.map_err(|e| format!("flush command failed: {e}"))?;

    let mut reply = String::new();
    BufReader::new(stream)
        .read_to_string(&mut reply)
        .await
        .map_err(|e| format!("read response failed: {e}"))?;
    if reply.is_empty() {
        return Err("empty response from control server".to_string());
    }
    Ok(reply)
}
async fn connect_supply(socket: &Path) -> Result<Option<UnixStream>, SupplyError> {
    let connection = tokio::time::timeout(SUPPLY_SOCKET_TIMEOUT, UnixStream::connect(socket))
        .await
        .map_err(|_| SupplyError::Unavailable(format!("connection to {} timed out", socket.display())))?;
    match connection {
        Ok(stream) => Ok(Some(stream)),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused) => Ok(None),
        Err(error) => Err(SupplyError::Unavailable(format!(
            "connect {} failed: {error}",
            socket.display()
        ))),
    }
}

/// Uses the selected daemon socket before trying to open a local journal.
pub(crate) async fn supply_route(socket: &Path, db_path: &Path) -> Result<SupplyRoute, SupplyError> {
    match connect_supply(socket).await? {
        Some(_) => Ok(SupplyRoute::Daemon),
        None => supply_lease_or_daemon(try_acquire_db_lock(db_path)),
    }
}

/// Reads the daemon's supply journal and includes tracked IDs outside its recent history.
pub(crate) async fn daemon_supply_history(
    socket: &Path,
    tracked_ids: &[String],
) -> Result<Option<Vec<SupplyOperation>>, SupplyError> {
    let Some(stream) = connect_supply(socket).await? else {
        return Ok(None);
    };
    let mut batches = tracked_ids.chunks(SUPPLY_HISTORY_IDS_PER_REQUEST);
    let mut operations = read_supply_history(stream, batches.next().unwrap_or_default()).await?;
    let mut seen: HashSet<_> = operations
        .iter()
        .map(|operation| operation.request.id.clone())
        .collect();
    for batch in batches {
        let stream = connect_supply(socket)
            .await?
            .ok_or_else(|| SupplyError::Unavailable("daemon disconnected during supply history refresh".into()))?;
        operations.extend(
            read_supply_history(stream, batch)
                .await?
                .into_iter()
                .filter(|operation| seen.insert(operation.request.id.clone())),
        );
    }
    Ok(Some(operations))
}

async fn read_supply_history(stream: UnixStream, tracked_ids: &[String]) -> Result<Vec<SupplyOperation>, SupplyError> {
    let body = serde_json::to_string(tracked_ids).map_err(|error| SupplyError::Invalid(error.to_string()))?;
    let line = format!("{SUPPLY_HISTORY_PREFIX}{body}\n");
    if line.len() > MAX_COMMAND_LEN {
        return Err(SupplyError::Invalid("supply history request is too long".into()));
    }
    let reply = tokio::time::timeout(SUPPLY_SOCKET_TIMEOUT, exchange_on(stream, &line))
        .await
        .map_err(|_| SupplyError::Unavailable("supply history reply timed out".into()))?
        .map_err(SupplyError::Unavailable)?;
    serde_json::from_str(&reply)
        .map_err(|error| SupplyError::Unavailable(format!("unreadable supply history: {error}")))?
}

pub(super) fn supply_lease_or_daemon(
    lease: anyhow::Result<Option<DaemonInstanceLock>>,
) -> Result<SupplyRoute, SupplyError> {
    match lease {
        Ok(Some(lease)) => Ok(SupplyRoute::Standalone(lease)),
        Ok(None) => Ok(SupplyRoute::LocalBusy),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == ErrorKind::PermissionDenied) =>
        {
            Ok(SupplyRoute::Daemon)
        }
        Err(error) => Err(SupplyError::Storage(error.to_string())),
    }
}

/// Points the operator to the submitting daemon and quotes custom paths for a Unix shell.
pub(super) fn submit_timeout(id: &str, socket: &Path) -> String {
    let command = "Timed out. Before resubmitting, check with liquidator supply-reconcile";
    if socket == super::default_sock_path() {
        return format!("{command} {id}");
    }
    let Some(path) = socket.to_str().filter(|path| !path.contains(char::is_control)) else {
        return format!("Timed out. Check operation {id} using the original --sock-path before resubmitting.");
    };
    format!("{command} --sock-path='{}' {id}", path.replace('\'', "'\\''"))
}

/// Routes a manual supply command through the database lease or the daemon socket.
pub(crate) async fn run_supply_command(
    socket: &Path,
    backend: Option<SupplyBackend>,
    command: SupplyCommand,
    local_context: impl Future<Output = Result<Arc<PipelineContext>, String>>,
) -> Result<SupplyOperation, SupplyError> {
    let stream = connect_supply(socket).await?;
    match (backend, &stream) {
        (Some(SupplyBackend::Daemon), None) => {
            return Err(SupplyError::Unavailable(format!(
                "daemon unavailable at {}",
                socket.display()
            )));
        }
        (Some(SupplyBackend::Standalone), Some(_)) => {
            return Err(SupplyError::Unavailable(
                "daemon started during standalone session".into(),
            ));
        }
        _ => {}
    }
    let Some(stream) = stream else {
        let ctx = local_context.await.map_err(SupplyError::Unavailable)?;
        let path = Path::new(&ctx.config.db_path);
        let _lease = supply_lease_or_daemon(try_acquire_db_lock(path))?.local_lease(socket)?;
        let wal = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
        return SupplyOperations::new(ctx, Arc::new(wal)).command_locally(command).await;
    };
    tokio::time::timeout(SUPPLY_SOCKET_TIMEOUT, send_supply(stream, &command))
        .await
        .unwrap_or_else(|_| {
            let message = match &command {
                SupplyCommand::Submit { request, .. } => submit_timeout(&request.id, socket),
                _ => "Timed out. Check the saved operation.".into(),
            };
            Err(SupplyError::Unavailable(message))
        })
}
