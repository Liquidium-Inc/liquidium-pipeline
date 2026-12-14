use std::path::Path;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::operator::ReconcileRequest;

use super::ControlCommand;
use super::protocol::{MAX_COMMAND_LEN, RECONCILE_PREFIX};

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

