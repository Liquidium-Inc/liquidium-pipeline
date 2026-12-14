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
