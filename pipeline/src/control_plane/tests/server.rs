use super::*;

struct SlowConsole(usize);

#[async_trait::async_trait]
impl OperatorConsole for SlowConsole {
    async fn reconcile(&self, _: ReconcileRequest) -> Result<String, String> {
        sleep(CLIENT_IO_TIMEOUT * 2).await;
        Ok("x".repeat(self.0))
    }
}

fn reconcile_line() -> String {
    let request = ReconcileRequest {
        liq_id: "1".into(),
        leg_id: None,
        action: crate::operator::ReconcileAction::Show,
    };
    format!("{RECONCILE_PREFIX}{}\n", serde_json::to_string(&request).unwrap())
}

struct BlockedConsole(Arc<Semaphore>);

#[async_trait::async_trait]
impl OperatorConsole for BlockedConsole {
    async fn reconcile(&self, _: ReconcileRequest) -> Result<String, String> {
        self.0.add_permits(1);
        std::future::pending().await
    }
}

#[tokio::test]
async fn paused_and_resumed_while_operator_slots_are_full() {
    let tmp = TempDir::new().unwrap();
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let listener = bind_control_listener(&path).unwrap();
    let paused = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(Semaphore::new(0));
    let server = tokio::spawn(serve_bound_listener_with_hook(
        listener,
        paused.clone(),
        None,
        Some(Arc::new(BlockedConsole(entered.clone()))),
    ));
    let line = reconcile_line();
    for _ in 0..MAX_OPERATOR_REQUESTS {
        let mut client = UnixStream::connect(&path).await.unwrap();
        client.write_all(line.as_bytes()).await.unwrap();
    }
    timeout(CLIENT_IO_TIMEOUT, entered.acquire_many(MAX_OPERATOR_REQUESTS as u32))
        .await
        .unwrap()
        .unwrap()
        .forget();
    timeout(CLIENT_IO_TIMEOUT, async {
        assert!(send_raw_command(&path, &line).await.starts_with("err:"));
        let reply = send_raw_command(&path, "supply-history []\n").await;
        let result = serde_json::from_str::<Result<Vec<SupplyOperation>, SupplyError>>(&reply).unwrap();
        assert!(matches!(result, Err(SupplyError::AtCapacity)));
        send_control_command(&path, ControlCommand::Pause).await.unwrap();
        assert!(paused.load(Ordering::SeqCst));
        send_control_command(&path, ControlCommand::Resume).await.unwrap();
        assert!(!paused.load(Ordering::SeqCst));
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test(start_paused = true)]
async fn io_deadlines_leave_command_execution_alone() {
    let paused = Arc::new(AtomicBool::new(false));
    let line = reconcile_line();
    let reply = socket_reply(line.as_bytes(), paused.clone(), Some(Arc::new(SlowConsole(1)))).await;
    assert_eq!(reply, "x\nok\n");

    let (mut client, server) = UnixStream::pair().unwrap();
    client.write_all(line.as_bytes()).await.unwrap();
    let err = handle_client(
        server,
        paused,
        None,
        Some(Arc::new(SlowConsole(8 << 20))),
        operator_slots(),
    )
    .await
    .unwrap_err();
    assert!(err.is::<tokio::time::error::Elapsed>());
}

#[tokio::test]
async fn idle_clients_release_capacity_for_the_next_command() {
    let tmp = TempDir::new().unwrap();
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let listener = bind_control_listener(&path).unwrap();
    let paused = Arc::new(AtomicBool::new(false));
    let server = tokio::spawn(serve_bound_listener(listener, paused.clone()));
    let mut idle = Vec::new();
    for _ in 0..MAX_CLIENTS {
        idle.push(UnixStream::connect(&path).await.unwrap());
    }
    let command = send_control_command(&path, ControlCommand::Pause);
    assert!(timeout(Duration::from_secs(2), command).await.unwrap().is_err());
    for mut client in idle {
        let mut buf = [0];
        assert_eq!(
            timeout(CLIENT_IO_TIMEOUT * 2, client.read(&mut buf))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
    assert!(!paused.load(Ordering::SeqCst));
    send_control_command(&path, ControlCommand::Pause).await.unwrap();
    assert!(paused.load(Ordering::SeqCst));
    server.abort();
}

/// Failures that leave the listener usable must not end the accept loop:
/// doing so would disable pause/resume for the rest of the process lifetime
/// while liquidations keep running.
#[test]
fn recoverable_accept_failures_are_classified_transient() {
    for kind in [
        std::io::ErrorKind::ConnectionAborted,
        std::io::ErrorKind::Interrupted,
        std::io::ErrorKind::WouldBlock,
        std::io::ErrorKind::OutOfMemory,
    ] {
        assert!(
            is_transient_accept_error(&std::io::Error::new(kind, "transient")),
            "{kind:?} should be retried"
        );
    }

    // EMFILE / ENFILE: descriptor exhaustion, surfaced only as an errno.
    for errno in [24, 23] {
        assert!(
            is_transient_accept_error(&std::io::Error::from_raw_os_error(errno)),
            "errno {errno} should be retried"
        );
    }
}

#[test]
fn unrecoverable_accept_failures_are_classified_fatal() {
    for kind in [
        std::io::ErrorKind::InvalidInput,
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::NotConnected,
    ] {
        assert!(
            !is_transient_accept_error(&std::io::Error::new(kind, "fatal")),
            "{kind:?} should not be retried"
        );
    }
}

#[tokio::test]
async fn pause_and_resume_commands_update_shared_flag() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let paused = Arc::new(AtomicBool::new(false));

    let server = tokio::spawn(run_control_server(path.clone(), paused.clone()));
    wait_for_socket(&path).await;

    send_control_command(&path, ControlCommand::Pause).await.expect("pause");
    assert!(paused.load(Ordering::SeqCst));

    send_control_command(&path, ControlCommand::Resume)
        .await
        .expect("resume");
    assert!(!paused.load(Ordering::SeqCst));

    server.abort();
}

#[tokio::test]
async fn invalid_command_returns_error_reply() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let paused = Arc::new(AtomicBool::new(false));

    let server = tokio::spawn(run_control_server(path.clone(), paused));
    wait_for_socket(&path).await;

    let reply = send_raw_command(&path, "bad\n").await;
    assert_eq!(reply.trim(), "err:invalid command");

    server.abort();
}

#[tokio::test]
async fn empty_command_returns_error_reply() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let paused = Arc::new(AtomicBool::new(false));

    let server = tokio::spawn(run_control_server(path.clone(), paused));
    wait_for_socket(&path).await;

    let reply = send_raw_command(&path, "\n").await;
    assert_eq!(reply.trim(), "err:empty");

    server.abort();
}

#[tokio::test]
async fn oversized_command_returns_error_reply() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let paused = Arc::new(AtomicBool::new(false));

    let server = tokio::spawn(run_control_server(path.clone(), paused));
    wait_for_socket(&path).await;

    let too_long = format!("{}\n", "a".repeat(super::MAX_COMMAND_LEN + 1));
    let reply = send_raw_command(&path, &too_long).await;
    assert_eq!(reply.trim(), "err:invalid command");

    server.abort();
}

#[tokio::test]
async fn concurrent_clients_are_handled() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let paused = Arc::new(AtomicBool::new(false));

    let server = tokio::spawn(run_control_server(path.clone(), paused.clone()));
    wait_for_socket(&path).await;

    let mut tasks = Vec::new();
    for i in 0..24 {
        let path = path.clone();
        tasks.push(tokio::spawn(async move {
            let cmd = if i % 2 == 0 {
                ControlCommand::Pause
            } else {
                ControlCommand::Resume
            };
            send_control_command(&path, cmd).await
        }));
    }

    for t in tasks {
        t.await.expect("join").expect("command");
    }

    send_control_command(&path, ControlCommand::Pause)
        .await
        .expect("server still responsive");
    assert!(paused.load(Ordering::SeqCst));

    server.abort();
}

#[tokio::test]
async fn reconcile_requests_reach_the_console_and_keep_the_report() {
    use crate::outbound::driver::OperatorDecision;
    use crate::operator::{ReconcileAction, ReconcileRequest};
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let listener = bind_control_listener(&path).expect("bind");
    let console: Arc<dyn crate::operator::OperatorConsole> = Arc::new(EchoConsole);
    let paused = Arc::new(AtomicBool::new(false));
    let server = tokio::spawn(super::serve_bound_listener_with_hook(listener, paused, None, Some(console)));
    let request = |action| ReconcileRequest {
        // Receipts and ids are case sensitive.
        liq_id: "Row-1720".to_string(),
        leg_id: None,
        action,
    };

    let report = super::send_reconcile(&path, &request(ReconcileAction::Show)).await.expect("show");
    assert_eq!(report, "row Row-1720: OperatorRequired\n  leg l1 at mexc: OperatorRequired");

    let landed = request(ReconcileAction::Answer(OperatorDecision::Landed {
        receipt: "123".to_string(),
    }));
    let report = super::send_reconcile(&path, &landed).await.expect("landed");
    assert_eq!(report, "settled payout in block 123");

    let report = super::send_reconcile(&path, &request(ReconcileAction::Release))
        .await
        .expect("release");
    assert!(report.is_empty());

    let error = super::send_reconcile(&path, &request(ReconcileAction::Answer(OperatorDecision::Absent)))
        .await
        .unwrap_err();
    assert_eq!(error, "leg waits for an answer:; check the chain");

    server.abort();
}

#[tokio::test]
async fn a_daemon_without_a_console_refuses_reconcile() {
    use crate::operator::{ReconcileAction, ReconcileRequest};
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let server = tokio::spawn(run_control_server(path.clone(), Arc::new(AtomicBool::new(false))));
    wait_for_socket(&path).await;

    let request = ReconcileRequest {
        liq_id: "1".to_string(),
        leg_id: None,
        action: ReconcileAction::Show,
    };
    let error = super::send_reconcile(&path, &request).await.unwrap_err();
    assert!(error.contains("no reconcile"), "{error}");

    server.abort();
}
