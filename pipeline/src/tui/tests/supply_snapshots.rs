//! Checks independent supply refreshes and partial pool failures.
use super::*;
use crate::tui::app::{
    BalanceRowData, BalancesSnapshot, SuppliesSnapshot, SupplyBalance, SupplyQueryError, SupplySnapshotError, Tab,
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
    }
}

fn snapshot(positions: Vec<SupplyBalance>) -> SuppliesSnapshot {
    SuppliesSnapshot {
        profile: Some(Principal::from_slice(&[9])),
        positions,
        at: chrono::Local::now(),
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
    let position = position(1, "ckBTC");
    let pool = position.pool.principal;
    app.withdraw_assets = vec![position.asset.clone()];
    app.apply_supplies(Ok(snapshot(vec![position])));
    app.withdraw.source = WithdrawSource::Supplied(pool);
    app.withdraw.destination = WithdrawDestination::Main;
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
    assert!(text.contains("Supplied → Main withdraws."));
    assert!(!text.contains("D deposit"));
    assert!(!text.contains("W withdraw"));
    assert!(!text.contains("n new"));
}
