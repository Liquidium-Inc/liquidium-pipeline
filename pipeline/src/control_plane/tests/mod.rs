use std::fs;
use std::os::unix::net as std_uds;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use super::*;
use super::daemon::acquire_db_lock;
use super::protocol::{ClientRequestError, MAX_COMMAND_LEN, RECONCILE_PREFIX, SUPPLY_PREFIX};

fn sock_path(tmp: &TempDir) -> std::path::PathBuf {
    tmp.path().join("ctl.sock")
}

fn skip_if_uds_unsupported(tmp: &TempDir) -> bool {
    let probe = tmp.path().join("probe.sock");
    match std_uds::UnixListener::bind(&probe) {
        Ok(listener) => {
            drop(listener);
            let _ = fs::remove_file(&probe);
            false
        }
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => {
            eprintln!("skipping test: unix sockets are not permitted in this environment");
            true
        }
        Err(err) => panic!("unexpected unix socket bind failure: {err}"),
    }
}

async fn wait_for_socket(path: &Path) {
    for _ in 0..100 {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("socket did not appear at {}", path.display());
}

async fn send_raw_command(path: &Path, cmd: &str) -> String {
    let mut stream = UnixStream::connect(path).await.expect("connect");
    stream.write_all(cmd.as_bytes()).await.expect("write");
    stream.shutdown().await.expect("shutdown");

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).await.expect("read");
    line
}

struct EchoConsole;

#[async_trait::async_trait]
impl crate::operator::OperatorConsole for EchoConsole {
    async fn reconcile(&self, request: super::ReconcileRequest) -> Result<String, String> {
        use crate::operator::ReconcileAction;
        use crate::outbound::driver::OperatorDecision;

        match request.action {
            ReconcileAction::Show => {
                Ok(format!("row {}: OperatorRequired\n  leg l1 at mexc: OperatorRequired\n", request.liq_id))
            }
            ReconcileAction::Release => Ok(String::new()),
            ReconcileAction::Answer(OperatorDecision::Landed { receipt }) => {
                Ok(format!("settled payout in block {receipt}"))
            }
            _ => Err("leg waits for an answer:\ncheck the chain".to_string()),
        }
    }
}

#[derive(Default)]
struct RecordingConsole {
    supply_ids: Mutex<Vec<String>>,
    supply_history_ids: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl OperatorConsole for RecordingConsole {
    async fn supply(&self, command: SupplyCommand) -> Result<SupplyOperation, SupplyError> {
        if let SupplyCommand::Status { id } = command {
            self.supply_ids.lock().unwrap().push(id);
        }
        Err(SupplyError::NotFound)
    }

    async fn supply_history(&self, tracked_ids: Vec<String>) -> Result<Vec<SupplyOperation>, SupplyError> {
        use crate::liquidation::supply_service::{SupplyAction, SupplyPhase, SupplyRequest};
        use candid::Principal;

        self.supply_history_ids
            .lock()
            .unwrap()
            .extend(tracked_ids.iter().cloned());
        Ok(tracked_ids
            .into_iter()
            .map(|id| {
                let mut op = SupplyOperation::new(
                    SupplyRequest {
                        id,
                        pool: Principal::anonymous(),
                        action: SupplyAction::Withdraw,
                        amount: "all".into(),
                    },
                    Principal::anonymous(),
                    Principal::anonymous(),
                    "http://localhost:8000".into(),
                );
                op.phase = SupplyPhase::Completed { receipt: "42".into() };
                op
            })
            .collect())
    }

    async fn reconcile(&self, request: ReconcileRequest) -> Result<String, String> {
        Ok(format!("row {}: ready\n", request.liq_id))
    }
}

fn operator_slots() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(MAX_OPERATOR_REQUESTS))
}

async fn socket_reply(request: &[u8], paused: Arc<AtomicBool>, operator: Option<Arc<dyn OperatorConsole>>) -> String {
    let (mut client, server) = UnixStream::pair().unwrap();
    let task = tokio::spawn(handle_client(server, paused, None, operator, operator_slots()));
    client.write_all(request).await.unwrap();
    client.shutdown().await.unwrap();
    let mut reply = String::new();
    client.read_to_string(&mut reply).await.unwrap();
    task.await.unwrap().unwrap();
    reply
}

mod client;
mod daemon;
mod protocol;
mod server;
mod socket;
