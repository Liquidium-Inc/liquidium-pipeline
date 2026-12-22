//! Checks pool transfers through the existing wallet form without moving funds.
use super::*;
use crate::liquidation::supply_service::{SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet};
use crate::tui::{
    app::{SuppliesSnapshot, SupplyBalance, SupplyDepositAddress, SupplyQueryError, Tab, test_app},
    input,
};
use candid::{Nat, Principal};
use liquidium_pipeline_core::{
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    types::protocol_types::{AssetType, LendingSupplyPool},
};

fn pool() -> Principal {
    Principal::from_slice(&[8])
}

fn app() -> App {
    let mut app = test_app();
    let token = ChainToken::Icp {
        ledger: Principal::from_slice(&[7]),
        symbol: "ckBTC".into(),
        decimals: 8,
        fee: Nat::from(10u8),
    };
    app.tab = Tab::Balances;
    app.balances_panel = BalancesPanel::Withdraw;
    app.withdraw_assets = vec![token.asset_id()];
    app.withdraw.asset_idx = 0;
    app.supplies = Some(SuppliesSnapshot {
        profile: Some(Principal::from_slice(&[9])),
        at: Local::now(),
        positions: vec![SupplyBalance {
            asset: token.asset_id(),
            pool: LendingSupplyPool {
                principal: pool(),
                asset_type: AssetType::CkAsset(Principal::from_slice(&[7])),
                frozen: false,
            },
            supplied: Ok(ChainTokenAmount::from_raw(token, Nat::from(100_000_000u64))),
            deposit_address: SupplyDepositAddress::ProfileMissing,
            claims: None,
        }],
    });
    app
}

fn saved(request: SupplyRequest, phase: SupplyPhase) -> SupplyOperation {
    let mut operation = SupplyOperation::new(
        request,
        Principal::anonymous(),
        Principal::anonymous(),
        "http://localhost:8000".into(),
    );
    operation.phase = phase;
    operation
}

#[test]
fn each_existing_wallet_can_deposit_to_the_selected_pool() {
    let asset = app().withdraw_assets[0].clone();
    for (source, wallet) in [
        (WithdrawSource::Main, SupplyWallet::Main),
        (WithdrawSource::Trader, SupplyWallet::Trader),
        (WithdrawSource::Recovery, SupplyWallet::Recovery),
        (WithdrawSource::Bridge, SupplyWallet::Bridge),
    ] {
        assert_eq!(
            supply_route(&asset, source, WithdrawDestination::Supplied(pool())).unwrap(),
            Some((
                pool(),
                SupplyAction::Deposit {
                    source: wallet,
                    asset: Some(asset.clone()),
                }
            ))
        );
    }
}

#[test]
fn retrying_all_with_a_different_ledger_cannot_reuse_the_pending_request() {
    let mut app = app();
    let mut asset = app.withdraw_assets[0].clone();
    let deposit = |asset| SupplyAction::Deposit {
        source: SupplyWallet::Main,
        asset: Some(asset),
    };
    app.supply_request(pool(), deposit(asset.clone()), "all".into())
        .unwrap();
    asset.address = Principal::from_slice(&[99]).to_text();
    assert!(matches!(
        app.supply_request(pool(), deposit(asset), "all".into()),
        Err(SupplyError::Busy)
    ));
}

#[test]
fn supplied_tokens_can_only_be_withdrawn_to_main() {
    let asset = app().withdraw_assets[0].clone();
    assert_eq!(
        supply_route(&asset, WithdrawSource::Supplied(pool()), WithdrawDestination::Main).unwrap(),
        Some((pool(), SupplyAction::Withdraw))
    );
    for destination in [
        WithdrawDestination::Resupply,
        WithdrawDestination::Trader,
        WithdrawDestination::Recovery,
        WithdrawDestination::Bridge,
        WithdrawDestination::Manual,
        WithdrawDestination::Supplied(pool()),
    ] {
        assert!(
            matches!(
                supply_route(&asset, WithdrawSource::Supplied(pool()), destination),
                Err(SupplyError::Invalid(_))
            ),
            "supplied withdrawals must reject {destination:?}"
        );
    }
}

#[test]
fn wallet_routes_still_use_the_existing_transfer_path() {
    let asset = app().withdraw_assets[0].clone();
    assert!(
        supply_route(&asset, WithdrawSource::Main, WithdrawDestination::Resupply)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        WithdrawDestination::Resupply.wallet(),
        Some(crate::commands::withdrawal::WithdrawDestination::Resupply)
    );
    assert!(
        supply_route(&asset, WithdrawSource::Recovery, WithdrawDestination::Main)
            .unwrap()
            .is_none()
    );
    assert!(
        supply_route(&asset, WithdrawSource::Bridge, WithdrawDestination::Manual)
            .unwrap()
            .is_none()
    );
    assert!(WithdrawSource::Supplied(pool()).wallet().is_none());
    assert!(WithdrawDestination::Supplied(pool()).wallet().is_none());
}

#[test]
fn selecting_supplied_as_source_forces_the_destination_to_main() {
    let mut app = app();
    app.withdraw.source = WithdrawSource::Bridge;
    app.withdraw.destination = WithdrawDestination::Manual;
    app.withdraw.field = WithdrawField::Source;
    input::step_withdraw_choice(&mut app, 1);
    assert_eq!(app.withdraw.source, WithdrawSource::Supplied(pool()));
    assert_eq!(app.withdraw.destination, WithdrawDestination::Main);
    assert_eq!(input::destination_options(&app), vec![WithdrawDestination::Main]);
}

#[test]
fn pool_choices_are_only_offered_for_the_matching_asset() {
    let mut app = app();
    assert!(input::source_options(&app).contains(&WithdrawSource::Supplied(pool())));
    assert!(input::destination_options(&app).contains(&WithdrawDestination::Supplied(pool())));
    assert!(input::destination_options(&app).contains(&WithdrawDestination::Resupply));
    app.withdraw_assets[0].chain = "ethereum".into();
    assert!(!input::destination_options(&app).contains(&WithdrawDestination::Resupply));
    assert!(!input::source_options(&app).contains(&WithdrawSource::Supplied(pool())));
    assert!(!input::destination_options(&app).contains(&WithdrawDestination::Supplied(pool())));
}

#[test]
fn failed_position_queries_do_not_hide_a_registered_pool() {
    let mut app = app();
    app.supplies.as_mut().unwrap().positions[0].supplied = Err(SupplyQueryError::Timeout);
    assert!(input::source_options(&app).contains(&WithdrawSource::Supplied(pool())));
}

#[test]
fn lost_replies_keep_the_same_request_and_block_a_different_intent() {
    let mut app = app();
    let request = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    app.withdraw.supply_request = Some(request.clone());
    app.apply_supply_reply(&request.id, Err(SupplyError::Unavailable("reply lost".into())));
    app.apply_supply_reply(&request.id, Err(SupplyError::AtCapacity));
    app.apply_supply_reply(&request.id, Err(SupplyError::Busy));
    assert_eq!(
        app.supply_request(pool(), SupplyAction::Withdraw, "all".into())
            .unwrap(),
        request
    );
    assert!(matches!(
        app.supply_request(pool(), SupplyAction::Withdraw, "2".into()),
        Err(SupplyError::Busy)
    ));
}

#[test]
fn definite_submit_refusals_let_the_operator_correct_the_request() {
    for refusal in [
        SupplyError::Invalid("amount is too long".into()),
        SupplyError::Busy,
        SupplyError::AtCapacity,
    ] {
        let mut app = app();
        let refused = app
            .supply_request(pool(), SupplyAction::Withdraw, "all".into())
            .unwrap();
        app.withdraw.supply_request = Some(refused.clone());
        app.apply_supply_reply(&refused.id, Err(refusal));

        let corrected = app.supply_request(pool(), SupplyAction::Withdraw, "2".into()).unwrap();
        assert_ne!(corrected.id, refused.id);
        assert_eq!(corrected.amount, "2");
    }
}

#[test]
fn withdrawing_reuses_the_form_id_after_the_pool_reservation_ends() {
    let mut app = app();
    let original = app.supply_request(pool(), SupplyAction::Withdraw, "30".into()).unwrap();
    app.withdraw.supply_request = Some(original.clone());
    let profile = Principal::anonymous();
    let mut operation = saved(
        original.clone(),
        SupplyPhase::Withdrawing {
            profile,
            shares_before: Some(100u8.into()),
            amount: 30u8.into(),
            expiry: 100,
        },
    );
    operation.withdrawal_claim = Some((profile, 30u8.into()));
    operation.owner = Principal::from_text(&app.config.liquidator_principal).unwrap();
    operation.lending_canister = Principal::from_text(&app.config.lending_canister).unwrap();
    operation.ic_url = app.config.ic_url.clone();
    app.apply_supply_reply(&original.id, Ok(operation.clone()));
    let mut other = operation.clone();
    other.request.id = uuid::Uuid::new_v4().to_string();
    other.phase = SupplyPhase::Queued;
    other.withdrawal_claim = None;
    for history in [vec![other, operation.clone()], vec![operation]] {
        app.apply_supply_history(std::time::Instant::now(), Ok(history));
        let repeat = app.supply_request(pool(), SupplyAction::Withdraw, "30".into()).unwrap();
        assert_eq!(repeat.id, original.id);
    }
    open_withdraw_panel(&mut app);
    let next = app.supply_request(pool(), SupplyAction::Withdraw, "30".into()).unwrap();
    assert_ne!(next.id, original.id);
}

#[test]
fn an_accepted_withdrawal_keeps_its_retry_id_until_the_form_is_reopened() {
    let mut app = app();
    let original = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    app.withdraw.supply_request = Some(original.clone());
    let mut operation = saved(
        original.clone(),
        SupplyPhase::Accepted {
            withdrawal: crate::persistance::AcceptedWithdrawal {
                amount: Nat::from(100u8),
                outflow_id: "withdraw_7".into(),
                ledger: pool(),
                pool: pool(),
                destination: Principal::anonymous(),
                budgeted_fees: 2u8.into(),
                accepted_at: 10,
            },
        },
    );
    operation.owner = Principal::from_text(&app.config.liquidator_principal).unwrap();
    operation.lending_canister = Principal::from_text(&app.config.lending_canister).unwrap();
    operation.ic_url = app.config.ic_url.clone();
    app.apply_supply_history(std::time::Instant::now(), Ok(vec![operation]));

    assert_eq!(
        app.supply_request(pool(), SupplyAction::Withdraw, "all".into())
            .unwrap(),
        original
    );
    app.apply_supply_history(std::time::Instant::now(), Ok(vec![]));
    assert_eq!(
        app.supply_request(pool(), SupplyAction::Withdraw, "all".into())
            .unwrap(),
        original
    );
    assert!(!app.begin_supply_submission(&original));
    assert!(!app.withdraw.in_flight);
    open_withdraw_panel(&mut app);
    let next = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    assert!(app.begin_supply_submission(&next));
    assert_ne!(next.id, original.id);
    assert!(app.active_supply_operation(pool()).is_none());
}

#[test]
fn live_status_updates_release_a_terminal_request_without_using_an_older_poll() {
    let mut app = app();
    let request = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    app.withdraw.supply_request = Some(request.clone());
    let old_read = std::time::Instant::now();
    app.apply_supply_reply(
        &request.id,
        Ok(saved(
            request.clone(),
            SupplyPhase::Completed {
                receipt: "payout-7".into(),
            },
        )),
    );
    app.apply_supply_history(old_read, Ok(vec![saved(request.clone(), SupplyPhase::Queued)]));
    assert!(
        matches!(&app.withdraw.supply_result, Some(Ok(operation)) if matches!(operation.phase, SupplyPhase::Completed { .. }))
    );
    let next = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    assert_ne!(next.id, request.id);
}

#[test]
fn a_restart_reuses_the_matching_accounts_active_request() {
    let mut app = app();
    let request = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    let mut operation = saved(request.clone(), SupplyPhase::Queued);
    operation.owner = Principal::from_text(&app.config.liquidator_principal).unwrap();
    operation.lending_canister = Principal::from_text(&app.config.lending_canister).unwrap();
    operation.ic_url = app.config.ic_url.clone();
    let mut restarted = test_app();
    restarted.supply_history = vec![operation];
    assert_eq!(
        restarted
            .supply_request(pool(), SupplyAction::Withdraw, "all".into())
            .unwrap(),
        request
    );
    restarted.config.ic_url = "https://another-network.example".into();
    assert_ne!(
        restarted
            .supply_request(pool(), SupplyAction::Withdraw, "all".into())
            .unwrap()
            .id,
        request.id
    );
}

#[test]
fn opening_a_transfer_does_not_start_an_exchange_address_lookup() {
    let mut app = app();
    let request = app.deposit.request;
    open_withdraw_panel(&mut app);
    assert!(matches!(app.balances_panel, BalancesPanel::Withdraw));
    assert!(!app.deposit.in_flight);
    assert_eq!(app.deposit.request, request);
}

#[test]
fn daemon_history_releases_the_tracked_request_when_its_payout_lands() {
    let mut app = app();
    let request = app
        .supply_request(pool(), SupplyAction::Withdraw, "all".into())
        .unwrap();
    app.withdraw.supply_request = Some(request.clone());
    app.apply_supply_reply(&request.id, Ok(saved(request.clone(), SupplyPhase::Queued)));
    assert_eq!(app.tracked_supply_ids(), vec![request.id.clone()]);
    assert!(matches!(
        app.supply_request(pool(), SupplyAction::Withdraw, "1".into()),
        Err(SupplyError::Busy)
    ));

    let finished = saved(request.clone(), SupplyPhase::Completed { receipt: "42".into() });
    app.apply_supply_history(std::time::Instant::now(), Ok(vec![finished]));
    assert!(app.tracked_supply_ids().is_empty());
    assert!(matches!(app.withdraw.supply_result, Some(Ok(ref operation)) if !operation.active()));
    assert_ne!(
        app.supply_request(pool(), SupplyAction::Withdraw, "1".into())
            .unwrap()
            .id,
        request.id
    );
}
