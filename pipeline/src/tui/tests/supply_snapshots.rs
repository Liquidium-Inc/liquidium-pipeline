//! Checks independent supply refreshes and partial pool failures.
use super::*;
use crate::tui::app::{
    BalanceRowData, BalancesSnapshot, SuppliesSnapshot, SupplyBalance, SupplyQueryError, SupplySnapshotError, Tab,
    test_app,
};
use candid::{Nat, Principal};
use crate::liquidation::supply_service::{SupplyOperation, SupplyRequest, SupplyWallet};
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
    }
}

fn snapshot(positions: Vec<SupplyBalance>) -> SuppliesSnapshot {
    SuppliesSnapshot {
        profile: Some(Principal::from_slice(&[9])),
        positions,
        at: chrono::Local::now(),
    }
}

fn app_with_pool() -> App {
    let mut app = test_app();
    let position = position(1, "ckBTC");
    app.tab = Tab::Balances;
    app.balances = Some(BalancesSnapshot {
        at: chrono::Local::now(),
        rows: vec![BalanceRowData {
            asset: position.asset.clone(),
            main: "2".into(),
            trader: "0".into(),
            recovery: "0".into(),
            bridge: "0".into(),
        }],
    });
    app.apply_supplies(Ok(snapshot(vec![position])));
    app
}

fn rendered_balances(app: &App) -> String {
    let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(150, 40)).unwrap();
    terminal.draw(|frame| draw_balances(frame, frame.size(), app)).unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect()
}

fn saved_operation(app: &App, phase: SupplyPhase) -> SupplyOperation {
    let position = &app.supplies.as_ref().unwrap().positions[0];
    let mut operation = SupplyOperation::new(
        SupplyRequest {
            id: uuid::Uuid::new_v4().to_string(),
            pool: position.pool.principal,
            action: SupplyAction::Deposit {
                source: SupplyWallet::Recovery,
            },
            amount: "1.25".into(),
        },
        Principal::from_text(&app.config.liquidator_principal).unwrap(),
        Principal::from_text(&app.config.lending_canister).unwrap(),
        app.config.ic_url.clone(),
    );
    operation.token = Some(position.supplied.as_ref().unwrap().token.clone());
    operation.phase = phase;
    operation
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
fn a_supply_form_uses_only_the_selected_assets_active_registered_pools() {
    let mut app = app_with_pool();
    let expected_pool = app.supplies.as_ref().unwrap().positions[0].pool.principal;
    let mut frozen = position(1, "ckBTC");
    frozen.pool.frozen = true;
    frozen.pool.principal = Principal::from_slice(&[50]);
    app.supplies.as_mut().unwrap().positions.insert(0, position(2, "ICP"));
    app.supplies.as_mut().unwrap().positions.insert(1, frozen);
    app.open_supply_form(SupplyAction::Deposit {
        source: crate::liquidation::supply_service::SupplyWallet::Main,
    });
    let form = app.supply_form.as_ref().unwrap();
    assert_eq!(form.selected_pool(), Some(expected_pool));
    assert_eq!(form.asset, app.balances.as_ref().unwrap().rows[0].asset);
    assert!(matches!(app.balances_panel, BalancesPanel::None));
}

#[test]
fn a_withdrawal_form_renders_main_and_supplied_tokens_without_a_liquidity_lookup() {
    let mut app = app_with_pool();
    app.open_supply_form(SupplyAction::Withdraw);
    let text = rendered_balances(&app);
    assert!(text.contains("Pool Withdraw → Main"));
    assert!(text.contains("To: Main"));
    assert!(text.contains("Supplied: ckBTC: 1.00000000"));
    assert!(!text.contains("Pool liquidity"));
}

#[test]
fn a_failed_position_lookup_is_shown_as_an_error_instead_of_zero_supply() {
    let mut app = app_with_pool();
    app.supplies.as_mut().unwrap().positions[0].supplied = Err(SupplyQueryError::Timeout);
    app.open_supply_form(SupplyAction::Deposit {
        source: crate::liquidation::supply_service::SupplyWallet::Recovery,
    });
    let text = rendered_balances(&app);
    assert!(text.contains("Pool Deposit"));
    assert!(text.contains("From: Recovery"));
    assert!(text.contains("Supplied: lookup failed:"));
}

#[test]
fn opening_a_form_without_balances_supplies_or_an_active_pool_is_refused() {
    let mut no_balances = test_app();
    no_balances.open_supply_form(SupplyAction::Withdraw);
    assert!(no_balances.supply_form.is_none());

    let mut no_supplies = app_with_pool();
    no_supplies.supplies = None;
    no_supplies.open_supply_form(SupplyAction::Withdraw);
    assert!(no_supplies.supply_form.is_none());

    let mut frozen = app_with_pool();
    frozen.supplies.as_mut().unwrap().positions[0].pool.frozen = true;
    frozen.open_supply_form(SupplyAction::Withdraw);
    assert!(frozen.supply_form.is_none());
}

#[test]
fn reopening_an_active_operation_preserves_its_original_request_and_source() {
    let mut app = app_with_pool();
    let saved = saved_operation(&app, SupplyPhase::Queued);
    let request = saved.request.clone();
    app.apply_supply_history(Ok(vec![saved]));
    app.open_supply_form(SupplyAction::Withdraw);
    let form = app.supply_form.as_mut().unwrap();
    assert_eq!(form.request_id(), Some(request.id.as_str()));
    assert_eq!(form.amount, request.amount);
    assert_eq!(form.account(), SupplyWallet::Recovery);
    assert_eq!(form.selected_pool(), Some(request.pool));
    let input = form.handle_key(crossterm::event::KeyEvent::new(
        crossterm::event::KeyCode::Enter,
        crossterm::event::KeyModifiers::NONE,
    ));
    assert!(matches!(input, crate::tui::supply_ui::SupplyInput::Submit(repeated) if repeated == request));
}

#[test]
fn an_active_operation_can_be_reopened_when_pool_discovery_fails_or_the_pool_freezes() {
    let mut app = app_with_pool();
    let saved = saved_operation(&app, SupplyPhase::Queued);
    let id = saved.request.id.clone();
    app.apply_supply_history(Ok(vec![saved]));
    app.supplies.as_mut().unwrap().positions[0].pool.frozen = true;
    app.open_supply_form(SupplyAction::Withdraw);
    assert_eq!(app.supply_form.as_ref().unwrap().request_id(), Some(id.as_str()));
    app.supply_form = None;
    app.supplies = None;
    app.open_supply_form(SupplyAction::Withdraw);
    assert_eq!(app.supply_form.as_ref().unwrap().request_id(), Some(id.as_str()));
}

#[test]
fn terminal_and_other_configuration_history_does_not_replace_a_new_request() {
    let mut app = app_with_pool();
    let completed = saved_operation(
        &app,
        SupplyPhase::Completed {
            receipt: "deposit-7".into(),
        },
    );
    let mut other_owner = saved_operation(&app, SupplyPhase::Queued);
    other_owner.owner = Principal::from_slice(&[50]);
    app.apply_supply_history(Ok(vec![completed.clone(), other_owner]));
    app.open_supply_form(SupplyAction::Withdraw);
    assert!(app.supply_form.as_ref().unwrap().request_id().is_none());
    app.supply_form = None;
    let text = supply_history_lines(&app, &app.balances.as_ref().unwrap().rows[0].asset)
        .iter()
        .map(|line| line.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains(&completed.request.id));
    assert!(text.contains("completed"));
    assert!(text.contains("other owner/network"));
}
