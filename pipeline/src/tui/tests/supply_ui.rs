//! Checks pool form editing and retry identity without contacting a daemon.
use super::*;

fn form(action: SupplyAction) -> SupplyForm {
    SupplyForm::new(
        AssetId {
            chain: "icp".into(),
            address: Principal::from_slice(&[7]).to_text(),
            symbol: "ckBTC".into(),
        },
        vec![Principal::from_slice(&[8]), Principal::from_slice(&[9])],
        action,
    )
}

fn deposit() -> SupplyForm {
    form(SupplyAction::Deposit {
        source: SupplyWallet::Main,
    })
}

fn press(form: &mut SupplyForm, code: KeyCode) -> SupplyInput {
    form.handle_key(KeyEvent::new(code, KeyModifiers::NONE))
}

fn submit(form: &mut SupplyForm) -> SupplyRequest {
    form.field = SupplyField::Submit;
    let SupplyInput::Submit(request) = press(form, KeyCode::Enter) else {
        panic!("expected a submit request");
    };
    request
}

fn operation(request: SupplyRequest) -> SupplyOperation {
    SupplyOperation::new(
        request,
        Principal::from_slice(&[1]),
        Principal::from_slice(&[2]),
        "http://localhost:8000".into(),
    )
}

fn submitted_app() -> (crate::tui::app::App, SupplyRequest) {
    let mut form = deposit();
    let request = submit(&mut form);
    let mut app = crate::tui::app::test_app();
    app.tab = crate::tui::app::Tab::Balances;
    app.supply_form = Some(form);
    (app, request)
}

async fn mock_daemon(
    request: SupplyRequest,
    replies: Vec<Option<crate::liquidation::supply_service::SupplyPhase>>,
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    tokio::task::JoinHandle<Vec<crate::liquidation::supply_service::SupplyCommand>>,
) {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("ctl.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let task = tokio::spawn(async move {
        let mut commands = Vec::new();
        for reply in replies {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            commands.push(serde_json::from_str(line.strip_prefix("supply ").unwrap()).unwrap());
            if let Some(phase) = reply {
                let mut saved = operation(request.clone());
                saved.phase = phase;
                let reply: Result<_, SupplyError> = Ok(saved);
                let line = format!("{}\n", serde_json::to_string(&reply).unwrap());
                reader.get_mut().write_all(line.as_bytes()).await.unwrap();
            }
        }
        commands
    });
    (directory, path, task)
}

#[test]
fn deposit_sources_cycle_through_all_wallets_while_withdrawals_stay_on_main() {
    let mut deposit = deposit();
    deposit.field = SupplyField::Account;
    for wallet in [
        SupplyWallet::Trader,
        SupplyWallet::Recovery,
        SupplyWallet::Bridge,
        SupplyWallet::Main,
    ] {
        press(&mut deposit, KeyCode::Right);
        assert_eq!(deposit.account(), wallet);
    }
    press(&mut deposit, KeyCode::Left);
    assert_eq!(deposit.account(), SupplyWallet::Bridge);

    let mut withdrawal = form(SupplyAction::Withdraw);
    withdrawal.field = SupplyField::Account;
    for key in [KeyCode::Left, KeyCode::Right] {
        press(&mut withdrawal, key);
        assert_eq!(withdrawal.account(), SupplyWallet::Main);
    }
    assert_eq!(submit(&mut withdrawal).action, SupplyAction::Withdraw);
}

#[test]
fn cancelled_amount_editing_consumes_shortcuts_and_restores_the_original_text() {
    let mut form = deposit();
    form.field = SupplyField::Amount;
    press(&mut form, KeyCode::Enter);
    assert!(matches!(press(&mut form, KeyCode::Char('q')), SupplyInput::Handled));
    assert!(form.paste("1.25\n"));
    assert!(matches!(press(&mut form, KeyCode::Esc), SupplyInput::Handled));
    assert_eq!(form.amount, "all");
    assert!(!form.editing());
    assert!(matches!(press(&mut form, KeyCode::Esc), SupplyInput::Close));
}

#[test]
fn pasted_amounts_keep_whole_characters_within_the_byte_limit() {
    let mut form = deposit();
    assert!(!form.paste("ignored"));
    form.field = SupplyField::Amount;
    press(&mut form, KeyCode::Enter);
    for _ in 0..3 {
        press(&mut form, KeyCode::Backspace);
    }
    assert!(form.paste(&format!("{}é", "1".repeat(MAX_AMOUNT_INPUT_BYTES - 1))));
    assert_eq!(form.amount.len(), MAX_AMOUNT_INPUT_BYTES - 1);
    form.paste("\n2\t");
    press(&mut form, KeyCode::Enter);
    assert_eq!(form.amount.len(), MAX_AMOUNT_INPUT_BYTES);
    assert!(form.amount.ends_with('2'));
    assert!(!form.editing());
}

#[test]
fn retrying_submission_keeps_the_original_pool_source_amount_and_request_id() {
    let mut form = deposit();
    let first = submit(&mut form);
    assert!(uuid::Uuid::parse_str(&first.id).is_ok());

    // Ignores edits after submission because the daemon may already have accepted the request.
    for field in [SupplyField::Pool, SupplyField::Account, SupplyField::Amount] {
        form.field = field;
        press(&mut form, KeyCode::Right);
        press(&mut form, KeyCode::Enter);
    }
    assert!(!form.editing());
    assert_eq!(submit(&mut form), first);
}

#[test]
fn choosing_another_pool_before_submission_uses_that_pool_and_wraps_backwards() {
    let mut form = deposit();
    press(&mut form, KeyCode::Left);
    assert_eq!(submit(&mut form).pool, Principal::from_slice(&[9]));
}

#[test]
fn a_form_without_a_pool_cannot_create_a_request() {
    let mut form = deposit();
    form.pools.clear();
    form.field = SupplyField::Submit;
    assert!(matches!(press(&mut form, KeyCode::Enter), SupplyInput::Handled));
    assert!(form.request.is_none());
}

#[test]
fn a_lost_or_mismatched_reply_never_replaces_the_submitted_request() {
    let mut form = deposit();
    let request = submit(&mut form);
    assert!(form.apply_reply(&request.id, Err(SupplyError::Unavailable("reply lost".into()))));
    assert!(!form.apply_reply("another-operation", Ok(operation(request.clone()))));
    assert!(matches!(form.reply, Some(Err(SupplyError::Unavailable(_)))));

    let mut different = request.clone();
    different.amount = "2".into();
    assert!(form.apply_reply(&request.id, Ok(operation(different))));
    assert!(matches!(form.reply, Some(Err(SupplyError::Unavailable(_)))));
    assert_eq!(submit(&mut form), request);
}

#[tokio::test]
async fn submit_and_status_keys_send_the_same_request_identity_to_the_daemon() {
    use crate::liquidation::supply_service::{SupplyCommand, SupplyPhase};
    let (mut app, request) = submitted_app();
    let (_directory, path, server) = mock_daemon(
        request.clone(),
        vec![
            Some(SupplyPhase::Queued),
            Some(SupplyPhase::Completed {
                receipt: "payout-7".into(),
            }),
        ],
    )
    .await;
    assert!(
        crate::tui::input::handle_supply_key(&mut app, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &path).await
    );
    assert!(
        matches!(&app.supply_form.as_ref().unwrap().reply, Some(Ok(saved)) if matches!(saved.phase, SupplyPhase::Queued))
    );
    assert!(
        crate::tui::input::handle_supply_key(&mut app, KeyEvent::new(KeyCode::Char('r'), KeyModifiers::NONE), &path)
            .await
    );
    assert!(
        matches!(&app.supply_form.as_ref().unwrap().reply, Some(Ok(saved)) if matches!(&saved.phase, SupplyPhase::Completed { receipt } if receipt == "payout-7"))
    );
    let commands = server.await.unwrap();
    assert!(matches!(&commands[0], SupplyCommand::Submit(saved) if saved == &request));
    assert!(matches!(&commands[1], SupplyCommand::Status { id } if id == &request.id));
}

#[tokio::test]
async fn a_disconnected_reply_leaves_the_form_ready_to_retry_the_original_request() {
    let (mut app, request) = submitted_app();
    let (_directory, path, server) = mock_daemon(request.clone(), vec![None]).await;
    crate::tui::input::handle_supply_key(&mut app, KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE), &path).await;
    server.await.unwrap();
    let form = app.supply_form.as_mut().unwrap();
    assert!(matches!(&form.reply, Some(Err(SupplyError::Unavailable(_)))));
    assert_eq!(submit(form), request);
}

#[test]
fn pasted_text_goes_only_to_the_open_supply_editor() {
    let mut app = crate::tui::app::test_app();
    app.tab = crate::tui::app::Tab::Balances;
    let mut form = deposit();
    form.field = SupplyField::Amount;
    press(&mut form, KeyCode::Enter);
    app.supply_form = Some(form);
    let wallet_amount = app.withdraw.amount.clone();
    crate::tui::input::handle_paste(&mut app, "1.25\n".into());
    assert_eq!(app.supply_form.as_ref().unwrap().amount, "all1.25");
    assert_eq!(app.withdraw.amount, wallet_amount);
}

#[test]
fn a_failed_history_refresh_keeps_the_last_known_operations_until_a_successful_refresh() {
    let mut form = deposit();
    let request = submit(&mut form);
    let mut app = crate::tui::app::test_app();
    app.apply_supply_history(Ok(vec![operation(request.clone())]));
    app.apply_supply_history(Err("journal unavailable".into()));
    assert_eq!(app.supply_history.len(), 1);
    assert_eq!(app.supply_history[0].request, request);
    assert!(app.supply_history_error.is_some());
    app.apply_supply_history(Ok(Vec::new()));
    assert!(app.supply_history.is_empty());
    assert!(app.supply_history_error.is_none());
}
