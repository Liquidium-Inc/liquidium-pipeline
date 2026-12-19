//! Checks independent supply refreshes and partial pool failures.
use super::*;
use crate::tui::app::{
    BalanceRowData, BalancesSnapshot, SuppliesSnapshot, SupplyBalance, SupplyDepositAddress, SupplyQueryError, SupplySnapshotError, Tab,
    test_app,
};
use candid::{Nat, Principal};
use liquidium_pipeline_core::{
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    types::protocol_types::{AssetType, LendingSupplyPool},
};

fn position(ledger: u8, symbol: &str) -> SupplyBalance {
    let token = ChainToken::Icp {
        ledger: Principal::from_slice(&[ledger]),
        symbol: symbol.into(),
        decimals: 8,
        fee: Nat::from(10u8),
    };
    SupplyBalance {
        asset: token.asset_id(),
        pool: LendingSupplyPool {
            principal: Principal::from_slice(&[ledger, 1]),
            asset_type: AssetType::CkAsset(Principal::from_slice(&[ledger])),
            frozen: false,
        },
        supplied: Ok(ChainTokenAmount::from_raw(token, Nat::from(100_000_000u64))),
        deposit_address: SupplyDepositAddress::ProfileMissing,
        claims: None,
    }
}

fn snapshot(positions: Vec<SupplyBalance>) -> SuppliesSnapshot {
    SuppliesSnapshot {
        profile: Some(Principal::from_slice(&[9])),
        positions,
        at: chrono::Local::now(),
    }
}

fn address_app() -> App {
    let mut app = test_app();
    let mut entry = position(1, "ckBTC");
    entry.deposit_address = SupplyDepositAddress::Available(icrc_ledger_types::icrc1::account::Account {
        owner: entry.pool.principal,
        subaccount: Some([9; 32]),
    });
    app.balances = Some(BalancesSnapshot {
        at: chrono::Local::now(),
        rows: vec![BalanceRowData {
            funding: None,
            asset: entry.asset.clone(),
            main: "1.5".into(),
            trader: "0".into(),
            recovery: "0".into(),
            bridge: "0".into(),
        }],
    });
    app.withdraw_assets = vec![entry.asset.clone()];
    app.apply_supplies(Ok(snapshot(vec![entry])));
    app
}

fn withdraw_panel_text(app: &App, width: u16, height: u16) -> String {
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
    terminal.draw(|frame| crate::tui::views::draw_ui(frame, app)).unwrap();
    let text = terminal
        .backend()
        .buffer()
        .content
        .chunks(usize::from(width))
        .flat_map(|row| row.iter().skip(usize::from(width) * 3 / 5))
        .map(|cell| cell.symbol())
        .collect::<String>();
    assert!(
        text.contains("Submit"),
        "missing submit row in {width}x{height}: {text}"
    );
    text
}

fn assert_visible_supply_id(text: &str, id: &str) {
    let compact: String = text
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-')
        .collect();
    assert!(compact.contains(id), "missing operation ID {id} in {text}");
}

#[test]
fn short_terminal_can_scroll_to_the_complete_pool_address() {
    let mut app = address_app();
    app.tab = Tab::Balances;
    let SupplyDepositAddress::Available(account) = &app.supplies.as_ref().unwrap().positions[0].deposit_address else {
        panic!("missing account")
    };
    let address = account.to_string();
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
    let mut found = false;
    for offset in 0..32 {
        app.address_scroll.set(offset);
        terminal.draw(|frame| crate::tui::views::draw_ui(frame, &app)).unwrap();
        let buffer = terminal.backend().buffer();
        let text: String = buffer.content.iter().map(|cell| cell.symbol()).collect();
        assert!(text.contains("PgUp/PgDn"));
        let compact: String = text.chars().filter(|c| !c.is_whitespace() && *c != '│').collect();
        found |= compact.contains(&address);
    }
    assert!(found);
    assert!(app.address_scroll.get() < 31);
}

#[test]
fn main_claim_uses_the_assets_decimal_precision() {
    use crate::accounting::wallet::{Debit, DebitId};

    for (symbol, decimals, expected) in [("ckUSDC", 6, "12.500000"), ("ICP", 8, "0.12500000")] {
        let token = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: symbol.into(),
            decimals,
            fee: Nat::from(10u8),
        };
        let debit = Debit {
            id: DebitId::Intent("liq-7".into()),
            amount: Nat::from(12_500_000u64),
        };
        assert_eq!(
            crate::tui::format::main_claim(&token, debit),
            format!(" · Main claimed {symbol}: {expected} by liq-7")
        );
    }
}

#[test]
fn large_main_claims_stay_visible_in_native_units() {
    use crate::accounting::wallet::{Debit, DebitId};

    for (decimals, amount) in [(8, Nat::from(u128::MAX) + 1u8), (39, Nat::from(1u8))] {
        let token = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "TOKEN".into(),
            decimals,
            fee: Nat::from(1u8),
        };
        let expected = format!(" · Main claimed TOKEN: {} native units by liq-7", amount.0);
        let debit = Debit {
            id: DebitId::Intent("liq-7".into()),
            amount,
        };
        assert_eq!(crate::tui::format::main_claim(&token, debit), expected);
    }
}

#[test]
fn short_terminal_shows_refresh_errors_above_stale_claims() {
    let mut app = address_app();
    app.tab = Tab::Balances;
    app.balances.as_mut().unwrap().rows[0].funding = Some("Main claimed ICP: 1.00000000 ".repeat(9));
    app.apply_supplies(Err(SupplySnapshotError::Timeout));
    app.supply_history_error = Some("unreachable".into());
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
    terminal.draw(|frame| crate::tui::views::draw_ui(frame, &app)).unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("Supply history error: unreachable"));
    assert!(text.contains("Supplies error:"));
}

#[test]
fn wrapped_main_claim_keeps_the_supply_status_visible() {
    let mut app = address_app();
    app.tab = Tab::Balances;
    app.balances.as_mut().unwrap().rows[0].funding =
        Some(format!("Main claimed ckBTC: 100.00000000 by {} · ", uuid::Uuid::nil()).repeat(3));
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(80, 24)).unwrap();
    terminal.draw(|frame| crate::tui::views::draw_ui(frame, &app)).unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("Updated @"));
    assert!(text.contains("Supplies updated @"));
    assert!(text.contains("Main claimed ckBTC: 100.00000000"));
}

#[test]
fn short_assets_table_scrolls_to_the_selected_balance() {
    let mut app = address_app();
    app.balances.as_mut().unwrap().rows = (1..=24)
        .map(|index| BalanceRowData {
            funding: None,
            asset: position(index, &format!("coin{index}")).asset,
            main: format!("balance{index}"),
            trader: "0".into(),
            recovery: "0".into(),
            bridge: "0".into(),
        })
        .collect();
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(120, 32)).unwrap();
    for index in [23, 12, 0] {
        app.balances_selected = index;
        terminal.draw(|frame| draw_balances(frame, frame.size(), &app)).unwrap();
        let text: String = terminal
            .backend()
            .buffer()
            .content
            .iter()
            .map(|cell| cell.symbol())
            .collect();
        assert!(text.contains(&format!("balance{}", index + 1)));
    }
}

#[test]
fn a_failed_refresh_keeps_the_last_known_supply_and_a_later_success_clears_the_error() {
    let mut app = test_app();
    let position = position(1, "ckBTC");
    let asset = position.asset.clone();
    app.apply_supplies(Ok(snapshot(vec![position])));
    let previous_time = app.supplies.as_ref().unwrap().at;
    app.supplies_loading = true;
    app.apply_supplies(Err(SupplySnapshotError::Pools("unreachable".into())));
    assert!(!app.supplies_loading);
    assert!(app.supplies_error.is_some());
    assert_eq!(app.supplies.as_ref().unwrap().at, previous_time);
    assert_eq!(supplied_cell(&app, &asset), "1.000000");
    app.apply_supplies(Ok(snapshot(vec![])));
    assert!(app.supplies_error.is_none());
    assert_eq!(supplied_cell(&app, &asset), "-");
}

#[test]
fn a_failed_first_supply_lookup_does_not_hide_wallet_balances_or_display_zero_supply() {
    let mut app = test_app();
    let asset = position(1, "ckBTC").asset;
    app.tab = Tab::Balances;
    app.balances = Some(BalancesSnapshot {
        at: chrono::Local::now(),
        rows: vec![BalanceRowData {
            funding: None,
            asset: asset.clone(),
            main: "1.5".into(),
            trader: "0".into(),
            recovery: "0".into(),
            bridge: "0".into(),
        }],
    });
    app.apply_supplies(Err(SupplySnapshotError::Timeout));
    assert_eq!(supplied_cell(&app, &asset), "error");
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(120, 35)).unwrap();
    terminal.draw(|frame| draw_balances(frame, frame.size(), &app)).unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("Supplies error:"));
    assert!(text.contains("1.5"));
}

#[test]
fn one_pool_error_does_not_hide_another_assets_supply_or_a_successful_position() {
    let mut app = test_app();
    let mut failed = position(1, "ckBTC");
    let failed_asset = failed.asset.clone();
    failed.supplied = Err(SupplyQueryError::Timeout);
    let available = position(2, "ICP");
    let available_asset = available.asset.clone();
    app.apply_supplies(Ok(snapshot(vec![failed, available])));
    assert!(app.supplies_error.is_none());
    assert_eq!(supplied_cell(&app, &failed_asset), "error");
    assert_eq!(supplied_cell(&app, &available_asset), "1.000000");
}

#[test]
fn pool_actions_render_in_the_existing_source_and_destination_form() {
    let mut app = test_app();
    let mut position = position(1, "ckBTC");
    let pool = position.pool.principal;
    let account = icrc_ledger_types::icrc1::account::Account {
        owner: pool,
        subaccount: Some([9; 32]),
    };
    position.deposit_address = SupplyDepositAddress::Available(account);
    app.withdraw_assets = vec![position.asset.clone()];
    app.apply_supplies(Ok(snapshot(vec![position])));
    app.withdraw.source = WithdrawSource::Supplied(pool);
    app.withdraw.destination = WithdrawDestination::Main;
    app.deposit.asset = app.withdraw_assets.first().cloned();
    app.deposit.network = Some("ICP".into());
    app.deposit.last = Some(Err("InvalidAccessKey".into()));
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(120, 40)).unwrap();
    terminal.draw(|frame| draw_withdraw(frame, frame.size(), &app)).unwrap();
    let text: String = terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect();
    assert!(text.contains("Source"));
    assert!(text.contains("Destination"));
    assert!(text.contains("supplied ("));
    assert!(!text.contains("Help"));
    assert!(!text.contains("MEXC deposit address:"));
    assert!(!text.contains("InvalidAccessKey"));
    assert!(!text.contains("D deposit"));
    assert!(!text.contains("W withdraw"));
    assert!(!text.contains("n new"));
}

#[test]
fn a_failed_address_lookup_keeps_the_supplied_balance_visible() {
    let mut app = test_app();
    let mut entry = position(1, "ckBTC");
    entry.deposit_address = SupplyDepositAddress::Failed(SupplyQueryError::Timeout);
    let asset = entry.asset.clone();
    let mut lines = Vec::new();
    append_pool_deposit_address(&mut lines, &entry);
    assert!(
        lines
            .iter()
            .any(|line| line.to_string().contains("Address unavailable:"))
    );
    app.apply_supplies(Ok(snapshot(vec![entry])));
    assert_eq!(supplied_cell(&app, &asset), "1.000000");
}

#[test]
fn an_unregistered_profile_does_not_show_a_default_pool_account() {
    let entry = position(1, "ckBTC");
    let mut lines = Vec::new();
    append_pool_deposit_address(&mut lines, &entry);
    assert!(lines.iter().any(|line| line.to_string().contains("Register a profile")));
    assert!(
        !lines
            .iter()
            .any(|line| line.to_string().contains(&entry.pool.principal.to_text()))
    );
}

#[test]
fn native_icp_also_shows_the_legacy_account_id_for_the_deposit_subaccount() {
    let mut entry = position(1, "ICP");
    entry.asset.address = crate::utils::ICP_LEDGER_PRINCIPAL.into();
    let account = icrc_ledger_types::icrc1::account::Account {
        owner: entry.pool.principal,
        subaccount: Some([9; 32]),
    };
    entry.deposit_address = SupplyDepositAddress::Available(account);
    let expected =
        ic_ledger_types::AccountIdentifier::new(&account.owner, &ic_ledger_types::Subaccount([9; 32])).to_hex();
    let mut lines = Vec::new();
    append_pool_deposit_address(&mut lines, &entry);
    assert!(
        lines
            .iter()
            .any(|line| line.to_string() == format!("ICP account ID: {expected}"))
    );
}

#[test]
fn deposit_addresses_use_one_full_width_panel_and_keep_the_complete_address() {
    let app = address_app();
    let lines = balance_address_lines(&app);
    let address = match &app.supplies.as_ref().unwrap().positions[0].deposit_address {
        SupplyDepositAddress::Available(account) => account.to_string(),
        _ => panic!("expected a deposit account"),
    };
    assert!(lines.iter().any(|line| line.to_string() == address));
    for (width, height) in [(160, 45), (100, 35)] {
        let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| draw_balances(frame, frame.size(), &app)).unwrap();
        let buffer = terminal.backend().buffer();
        let rows: Vec<String> = buffer
            .content
            .chunks(usize::from(width))
            .map(|row| row.iter().map(|cell| cell.symbol()).collect())
            .collect();
        let address_row = rows.iter().position(|row| row.contains("Deposit addresses")).unwrap();
        assert!(rows[address_row].starts_with('┌'));
        assert!(rows[address_row].ends_with('┐'));
        assert!(rows.iter().any(|row| row.contains("Wallet deposit")));
        assert!(rows.iter().any(|row| row.contains("Bridge accounts")));
        assert!(address_row > rows.iter().position(|row| row.contains("Assets")).unwrap());
        let compact: String = rows
            .iter()
            .skip(address_row)
            .map(|row| {
                row.chars()
                    .skip(1)
                    .take(usize::from(width) - 2)
                    .filter(|character| !character.is_whitespace())
                    .collect::<String>()
            })
            .collect();
        assert!(
            compact.contains(&address),
            "complete deposit address at {width} columns"
        );
    }
}

#[test]
fn opening_a_transfer_keeps_panel_dimensions_and_has_no_help_panel() {
    for (width, height) in [(160, 45), (100, 35)] {
        let mut app = address_app();
        let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
        terminal.draw(|frame| draw_balances(frame, frame.size(), &app)).unwrap();
        let before = terminal.backend().buffer().clone();
        crate::tui::withdraw::open_withdraw_panel(&mut app);
        terminal.draw(|frame| draw_balances(frame, frame.size(), &app)).unwrap();
        let after = terminal.backend().buffer();
        for (old, new) in before
            .content
            .chunks(usize::from(width))
            .zip(after.content.chunks(usize::from(width)))
        {
            let old: String = old.iter().map(|cell| cell.symbol()).collect();
            let new: String = new.iter().map(|cell| cell.symbol()).collect();
            if old.contains("Assets") {
                assert_eq!(old.find("┐┌"), new.find("┐┌"), "asset and form widths must stay fixed");
                assert!(new.contains("Withdraw"));
            }
            if old.contains("Deposit addresses") {
                assert_eq!(old, new, "address panel must stay at the same position");
            }
            assert!(!new.contains("Help"));
        }
    }
}

#[test]
fn short_terminal_shows_the_reason_for_a_first_supply_refusal() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyError};

    for (error, expected) in [
        (SupplyError::AtCapacity, "operator capacity exhausted, retry later"),
        (SupplyError::Busy, "this pool has another supply operation in progress"),
        (SupplyError::Invalid("amount is too long".into()), "amount is too long"),
    ] {
        let mut app = address_app();
        app.tab = Tab::Balances;
        crate::tui::withdraw::open_withdraw_panel(&mut app);
        let pool = app.supplies.as_ref().unwrap().positions[0].pool.principal;
        app.withdraw.source = WithdrawSource::Supplied(pool);
        app.withdraw.destination = WithdrawDestination::Main;
        let request = app.supply_request(pool, SupplyAction::Withdraw, "all".into()).unwrap();
        app.withdraw.supply_request = Some(request.clone());
        app.apply_supply_reply(&request.id, Err(error));

        for (width, height, refreshing) in [(80, 24, false), (80, 24, true), (100, 35, false)] {
            app.supplies_loading = refreshing;
            let text = withdraw_panel_text(&app, width, height);
            let compact: String = text.chars().filter(char::is_ascii_alphanumeric).collect();
            let expected: String = expected.chars().filter(char::is_ascii_alphanumeric).collect();
            assert!(compact.contains(&expected), "missing refusal in {text}");
        }
    }
}

#[test]
fn short_terminal_keeps_the_submitted_id_visible_after_a_timeout() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyError, SupplyOperation};

    for (width, height) in [(80, 24), (100, 35)] {
        let mut app = address_app();
        app.tab = Tab::Balances;
        crate::tui::withdraw::open_withdraw_panel(&mut app);
        let pool = app.supplies.as_ref().unwrap().positions[0].pool.principal;
        app.withdraw.source = WithdrawSource::Supplied(pool);
        app.withdraw.destination = WithdrawDestination::Main;
        let request = app.supply_request(pool, SupplyAction::Withdraw, "all".into()).unwrap();
        app.withdraw.supply_request = Some(request.clone());
        app.apply_supply_reply(
            &request.id,
            Err(SupplyError::Unavailable(format!(
                "Timed out. Before resubmitting, check with liquidator supply-reconcile {}",
                request.id
            ))),
        );
        let text = withdraw_panel_text(&app, width, height);
        assert_visible_supply_id(&text, &request.id);
        assert!(text.contains("Check ID before retrying"));
        app.apply_supply_reply(&request.id, Err(SupplyError::Busy));
        assert_visible_supply_id(&withdraw_panel_text(&app, width, height), &request.id);

        let mut other = request.clone();
        other.id = uuid::Uuid::new_v4().to_string();
        app.supply_history.push(SupplyOperation::new(
            other,
            Principal::from_text(&app.config.liquidator_principal).unwrap(),
            Principal::from_text(&app.config.lending_canister).unwrap(),
            app.config.ic_url.clone(),
        ));
        assert_visible_supply_id(&withdraw_panel_text(&app, width, height), &request.id);

        app.withdraw.in_flight = true;
        assert!(!withdraw_panel_text(&app, width, height).contains("Check ID before retrying"));
    }
}

#[test]
fn short_terminal_keeps_the_complete_operation_id_above_the_review_reason() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyOperation, SupplyPhase};

    for (width, height) in [(100, 35), (80, 24)] {
        let mut app = address_app();
        app.tab = Tab::Balances;
        app.balances.as_mut().unwrap().rows[0].funding =
            Some(format!(" · Main claimed ckBTC: 100.00000000 by {}", uuid::Uuid::nil()).repeat(2));
        crate::tui::withdraw::open_withdraw_panel(&mut app);
        let pool = app.supplies.as_ref().unwrap().positions[0].pool.principal;
        app.withdraw.source = WithdrawSource::Supplied(pool);
        app.withdraw.destination = WithdrawDestination::Main;
        let request = app.supply_request(pool, SupplyAction::Withdraw, "all".into()).unwrap();
        app.withdraw.supply_request = Some(request.clone());
        let mut operation = SupplyOperation::new(
            request.clone(),
            Principal::anonymous(),
            Principal::anonymous(),
            app.config.ic_url.clone(),
        );
        operation.phase = SupplyPhase::NeedsReview {
            reason: "Lending did not return a withdrawal receipt and the outflow requires manual verification"
                .into(),
            previous: Box::new(SupplyPhase::Withdrawing {
                amount: Nat::from(100u8),
                profile: Principal::anonymous(),
                shares_before: None,
                expiry: 1000,
            }),
        };
        app.apply_supply_reply(&request.id, Ok(operation));

        assert_visible_supply_id(&withdraw_panel_text(&app, width, height), &request.id);
    }
}
