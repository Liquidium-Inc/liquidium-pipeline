//! Checks framing and command dispatch without executing money-moving operations.
use super::*;

#[test]
fn plain_commands_accept_case_and_whitespace_without_relaxing_structured_prefixes() {
    for (line, command) in [
        ("pause\n", ControlCommand::Pause),
        ("  PAUSE \r\n", ControlCommand::Pause),
        ("ReSuMe\n", ControlCommand::Resume),
    ] {
        assert_eq!(parse_client_request(line), Ok(ClientRequest::Control(command)));
    }
    for line in ["SUPPLY {}\n", "Reconcile {}\n", "unknown\n", "supply\n", "reconcile\n"] {
        assert_eq!(parse_client_request(line), Err(ClientRequestError::Invalid));
    }
}

#[test]
fn frame_validation_preserves_the_byte_limit_and_requires_a_newline() {
    let at_limit = format!("pause{}\n", " ".repeat(MAX_COMMAND_LEN - 6));
    assert_eq!(at_limit.len(), MAX_COMMAND_LEN);
    assert_eq!(
        parse_client_request(&at_limit),
        Ok(ClientRequest::Control(ControlCommand::Pause))
    );
    let over_limit = format!("pause{}\n", " ".repeat(MAX_COMMAND_LEN - 5));
    assert_eq!(parse_client_request(&over_limit), Err(ClientRequestError::Invalid));
    for line in ["pause", " ", "supply {}"] {
        assert_eq!(parse_client_request(line), Err(ClientRequestError::Invalid));
    }
    for line in ["", "\n", " \t\r\n"] {
        assert_eq!(parse_client_request(line), Err(ClientRequestError::Empty));
    }
}

#[test]
fn structured_payloads_keep_case_sensitive_ids() {
    assert_eq!(
        parse_client_request("  supply {\"id\":\"Row-AbC\"} \r\n"),
        Ok(ClientRequest::Supply("{\"id\":\"Row-AbC\"}"))
    );
    assert_eq!(
        parse_client_request("reconcile {\"id\":\"Tx-AbC\"}\n"),
        Ok(ClientRequest::Reconcile("{\"id\":\"Tx-AbC\"}"))
    );
}

#[test]
fn pause_hooks_run_only_for_actual_transitions() {
    let paused = AtomicBool::new(false);
    let transitions = Arc::new(Mutex::new(Vec::new()));
    let recorded = transitions.clone();
    let hook: TransitionHook = Arc::new(move |value| recorded.lock().unwrap().push(value));
    apply_control_command(ControlCommand::Pause, &paused, Some(&hook));
    apply_control_command(ControlCommand::Pause, &paused, Some(&hook));
    assert!(paused.load(Ordering::SeqCst));
    apply_control_command(ControlCommand::Resume, &paused, Some(&hook));
    apply_control_command(ControlCommand::Resume, &paused, Some(&hook));
    assert!(!paused.load(Ordering::SeqCst));
    assert_eq!(*transitions.lock().unwrap(), vec![true, false]);
}

#[tokio::test]
async fn rejected_frames_do_not_change_state_or_reach_the_operator() {
    let paused = Arc::new(AtomicBool::new(false));
    let console = Arc::new(RecordingConsole::default());
    let oversized = format!("supply {}\n", "x".repeat(MAX_COMMAND_LEN));
    for request in ["pause", oversized.as_str()] {
        assert_eq!(
            socket_reply(request.as_bytes(), paused.clone(), Some(console.clone())).await,
            "err:invalid command\n"
        );
    }
    assert!(!paused.load(Ordering::SeqCst));
    assert!(console.supply_ids.lock().unwrap().is_empty());
}

#[tokio::test]
async fn supply_replies_remain_typed_json_and_preserve_ids() {
    let console = Arc::new(RecordingConsole::default());
    let command = SupplyCommand::Status {
        id: "Case-Sensitive-ID".into(),
    };
    let request = format!("{SUPPLY_PREFIX}{}\n", serde_json::to_string(&command).unwrap());
    let reply = socket_reply(
        request.as_bytes(),
        Arc::new(AtomicBool::new(false)),
        Some(console.clone()),
    )
    .await;
    let decoded: Result<SupplyOperation, SupplyError> = serde_json::from_str(&reply).unwrap();
    assert!(matches!(decoded, Err(SupplyError::NotFound)));
    assert_eq!(reply.matches('\n').count(), 1);
    assert_eq!(*console.supply_ids.lock().unwrap(), vec!["Case-Sensitive-ID"]);
}

#[tokio::test]
async fn reconcile_replies_keep_the_report_and_final_text_status() {
    let request = ReconcileRequest {
        liq_id: "Row-AbC".into(),
        leg_id: None,
        action: crate::operator::ReconcileAction::Show,
    };
    let line = format!("{RECONCILE_PREFIX}{}\n", serde_json::to_string(&request).unwrap());
    let reply = socket_reply(
        line.as_bytes(),
        Arc::new(AtomicBool::new(false)),
        Some(Arc::new(RecordingConsole::default())),
    )
    .await;
    assert_eq!(reply, "row Row-AbC: ready\nok\n");
}

#[tokio::test]
async fn supply_json_is_validated_before_the_operator_is_required() {
    assert!(matches!(
        run_supply_request(None, "invalid JSON").await,
        Err(SupplyError::Invalid(_))
    ));
    let payload = serde_json::to_string(&SupplyCommand::Status { id: "id".into() }).unwrap();
    assert!(matches!(
        run_supply_request(None, &payload).await,
        Err(SupplyError::Unavailable(_))
    ));
}
