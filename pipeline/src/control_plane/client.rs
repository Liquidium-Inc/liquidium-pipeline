use std::{io::ErrorKind, path::Path, sync::Arc, time::Duration};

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
use super::protocol::{MAX_COMMAND_LEN, RECONCILE_PREFIX, SUPPLY_PREFIX};

/// Sends a supply request without interpreting a lost reply as a refused operation.
pub async fn send_supply(
    sock_path: &Path,
    command: &SupplyCommand,
) -> Result<SupplyOperation, SupplyError> {
    let body = serde_json::to_string(command).map_err(|e| SupplyError::Invalid(e.to_string()))?;
    let line = format!("{SUPPLY_PREFIX}{body}\n");
    if line.len() > MAX_COMMAND_LEN {
        return Err(SupplyError::Invalid("supply request is too long".into()));
    }
    let reply = exchange(sock_path, &line).await.map_err(SupplyError::Unavailable)?;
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
    let mut stream = UnixStream::connect(sock_path)
        .await
        .map_err(|e| format!("connect {} failed: {e}", sock_path.display()))?;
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
/// Uses the daemon when another process owns the database or its lock file is private.
pub(crate) fn supply_db_lease(ctx: &PipelineContext) -> Result<Option<DaemonInstanceLock>, SupplyError> {
    supply_lease_or_daemon(try_acquire_db_lock(Path::new(&ctx.config.db_path)))
}

pub(super) fn supply_lease_or_daemon<T>(lease: anyhow::Result<Option<T>>) -> Result<Option<T>, SupplyError> {
    match lease {
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|e| e.kind() == ErrorKind::PermissionDenied) =>
        {
            Ok(None)
        }
        result => result.map_err(|error| SupplyError::Storage(error.to_string())),
    }
}

/// Routes a manual supply command through the database lease or the daemon socket.
pub(crate) async fn run_supply_command(
    ctx: Arc<PipelineContext>,
    socket: &Path,
    command: SupplyCommand,
) -> Result<SupplyOperation, SupplyError> {
    if let Some(_lease) = supply_db_lease(&ctx)? {
        let wal = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
        let service = SupplyOperations::new(ctx, Arc::new(wal));
        return service.command_locally(command).await;
    }
    tokio::time::timeout(Duration::from_secs(5), send_supply(socket, &command))
        .await
        .unwrap_or_else(|_| {
            let message = if matches!(command, SupplyCommand::Submit(_)) {
                "reply timed out; retry keeps the original operation id"
            } else {
                "reply timed out; check the saved operation"
            };
            Err(SupplyError::Unavailable(message.into()))
        })
}
