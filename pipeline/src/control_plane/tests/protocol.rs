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
        Some(Arc::new(RecordingConsole)),
    )
    .await;
    assert_eq!(reply, "row Row-AbC: ready\nok\n");
}

