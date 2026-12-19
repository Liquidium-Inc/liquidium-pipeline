use super::*;
use crate::{
    liquidation::{
        share_position_adapter::SharePosition, supply_reservations::SupplyPositionKey,
    },
    persistance::{
        LiquidationIntentStatus, ResultStatus, ShareHolding,
        supply_records::{HoldingScope, WithdrawalAttribution},
    },
};
use crate::outbound::driver::LedgerTransferAttempt;
use diesel::{
    Connection, RunQueryDsl,
    connection::SimpleConnection,
    sql_types::{Integer, Nullable, Text},
};

use liquidium_pipeline_core::tokens::chain_token::ChainToken;

fn insert_result(connection: &mut diesel::SqliteConnection, id: &str, status: ResultStatus, metadata: &str) {
    diesel::sql_query(
        "INSERT INTO liquidation_results (liq_id, status, created_at, updated_at, meta_json) VALUES (?, ?, 0, 0, ?)",
    )
    .bind::<Text, _>(id)
    .bind::<Integer, _>(status as i32)
    .bind::<Text, _>(metadata)
    .execute(connection)
    .unwrap();
}

fn insert_intent(
    connection: &mut diesel::SqliteConnection,
    request: &serde_json::Value,
    receipt: Option<&serde_json::Value>,
) {
    diesel::sql_query(
        "INSERT INTO liquidation_intents
         (intent_id, liquidation_id, status, request_json, receipt_json, created_at, updated_at)
         VALUES ('intent', '1', ?, ?, ?, 0, 0)",
    )
    .bind::<Integer, _>(LiquidationIntentStatus::Accepted as i32)
    .bind::<Text, _>(request.to_string())
    .bind::<Nullable<Text>, _>(receipt.map(ToString::to_string))
    .execute(connection)
    .unwrap();
}

fn key(pool: Principal) -> SupplyPositionKey {
    SupplyPositionKey {
        profile: Principal::from_slice(&[1]),
        pool,
    }
}

fn position() -> SharePosition {
    SharePosition {
        ledger: Principal::anonymous(),
        native: 200u8.into(),
        shares: 200u8.into(),
        lending_index: Some(Nat::from(liquidium_pipeline_core::ray_math::RAY)),
    }
}

fn free_shares(wal: &SqliteWalStore, pool: Principal) -> anyhow::Result<Nat> {
    Ok(wal
        .withdrawal_capacity(&wal.position_checkpoint(key(pool))?, &position())?
        .available_shares()
        .clone())
}

#[test]
fn a_trader_deposit_missing_its_ledger_only_holds_the_source_wallet() {
    use crate::accounting::wallet::{Wallet, WalletJournal};
    let (file, wal) = journal();
    let mut op = save_new(
        &wal,
        SupplyRequest {
            action: SupplyAction::Deposit {
                source: SupplyWallet::Trader,
                asset: None,
            },
            ..request()
        },
    );
    op.phase = funding();
    assert!(op.token.is_none());
    assert!(wal.save_supply_operation(&op).is_err());
    let mut conn = diesel::SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
    diesel::sql_query("UPDATE supply_operations SET state_json = ? WHERE operation_id = ?")
        .bind::<Text, _>(serde_json::to_string(&op).unwrap())
        .bind::<Text, _>(&op.request.id)
        .execute(&mut conn)
        .unwrap();
    let ledger = Principal::from_slice(&[11]);
    assert!(wal.obligations(Wallet::Trader(pool()), ledger).is_err());
    op.park("missing ledger");
    wal.save_supply_operation(&op).unwrap();
    op.token = Some(ChainToken::Icp {
        ledger,
        symbol: "ICP".into(),
        decimals: 8,
        fee: 10u8.into(),
    });
    assert!(wal.save_supply_operation(&op).is_err());
    assert!(wal.obligations(Wallet::Trader(pool()), ledger).is_err());
    for wallet in [
        Wallet::Main(op.owner),
        Wallet::Resupply(pool()),
        Wallet::Trader(op.owner),
    ] {
        assert!(wal.obligations(wallet, ledger).unwrap().debits.is_empty());
    }
}

#[test]
fn a_legacy_funding_operation_resumes_as_a_replay() {
    let mut saved = serde_json::to_value(operation(funding())).unwrap();
    saved.as_object_mut().unwrap().remove("funding_attempt");
    let restored: SupplyOperation = serde_json::from_value(saved).unwrap();
    assert_eq!(restored.funding_attempt, LedgerTransferAttempt::Replay);
}

#[test]
fn a_duplicate_id_keeps_the_saved_transfer_and_a_different_request_is_refused() {
    let (_file, wal) = journal();
    let request = request();
    let mut op = save_new(&wal, request.clone());
    op.phase = SupplyPhase::Funding {
        prepared: prepared(),
        profile: pool(),
        source_account: Principal::from_slice(&[3]).into(),
    };
    wal.save_supply_operation(&op).unwrap();
    // Returns the saved transfer instead of creating a replacement for a repeated request.
    let repeated = save_new(&wal, request.clone());
    assert!(matches!(repeated.phase, SupplyPhase::Funding { ref prepared, .. } if prepared.identity == "12345"));
    let mut changed = request;
    changed.amount = "2".into();
    assert!(
        wal.insert_supply_operation(changed, op.owner, op.lending_canister, op.ic_url)
            .is_err()
    );
}

#[test]
fn a_restart_keeps_an_unknown_withdrawal_active_and_preserves_its_expiry() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    let mut req = request();
    req.action = SupplyAction::Withdraw;
    let mut op = save_new(&wal, req);
    let before = wal.position_checkpoint(key(pool())).unwrap();
    op.withdrawal_ingress = Some(ic_agent::RequestId::new(&[1; 32]));
    op.phase = SupplyPhase::Withdrawing {
        profile: key(pool()).profile,
        shares_before: Some(200u8.into()),
        amount: Nat::from(100u64),
        expiry: 123456,
    };
    assert!(wal.save_withdrawal(&op, &before).is_err());
    op.withdrawal_claim = Some((Principal::anonymous(), 100u8.into()));
    assert!(wal.save_withdrawal(&op, &before).is_err());
    op.withdrawal_claim = Some((key(pool()).profile, 100u8.into()));
    wal.save_withdrawal(&op, &before).unwrap();
    // Reopens from disk to prove the saved intent survives a daemon restart.
    drop(wal);
    let reopened = SqliteWalStore::new(path).unwrap();
    let operations = reopened.active_supply_operations().unwrap();
    assert_eq!(operations.len(), 1);
    assert!(matches!(
        operations[0].phase,
        SupplyPhase::Withdrawing {
            expiry: 123456,
            ..
        }
    ));
    assert!(!reopened.supply_pool_busy(pool()).unwrap());
    assert_eq!(free_shares(&reopened, pool()).unwrap(), 100u8);
    assert_eq!(free_shares(&reopened, Principal::from_slice(&[99])).unwrap(), 200u8);
}

#[test]
fn a_step_timeout_recovers_the_phase_written_before_the_send_and_parks_when_due() {
    let (_file, wal) = journal();
    let mut operation = save_new(&wal, request());
    operation.phase = funding();
    wal.save_supply_operation(&operation).unwrap();
    let recovered = super::super::reload_timed_out_operation(&wal, &operation.request.id).unwrap();
    assert!(matches!(recovered.phase, SupplyPhase::Funding { .. }));
    operation.created_at -= super::super::OPERATION_REVIEW_SECS + 1;
    wal.save_supply_operation(&operation).unwrap();
    let recovered = super::super::reload_timed_out_operation(&wal, &operation.request.id).unwrap();
    assert!(matches!(
        recovered.phase,
        SupplyPhase::NeedsReview { previous, .. }
            if matches!(&*previous, SupplyPhase::Funding { prepared, .. } if prepared.identity == "12345")
    ));
}

#[test]
fn malformed_result_uses_the_intake_receipt_to_protect_only_the_affected_pool() {
    let (file, wal) = journal();
    let mut connection = diesel::SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
    insert_result(&mut connection, "1", ResultStatus::Unresumable, "{ unreadable");
    let receipt = serde_json::json!({
        "request": {"liquidation": {"collateral_pool_id": pool()}},
        "liquidation_result": {"collateral_share_receiver": Principal::from_slice(&[1])},
    });
    insert_intent(&mut connection, &serde_json::json!({}), Some(&receipt));

    assert!(free_shares(&wal, pool()).is_err());
    assert_eq!(free_shares(&wal, Principal::from_slice(&[99])).unwrap(), 200u8);

    let token_receipt = serde_json::json!({
        "request": {"liquidation": {"collateral_pool_id": pool()}},
        "liquidation_result": {"collateral_share_receiver": null},
    });
    diesel::sql_query("UPDATE liquidation_intents SET receipt_json = ? WHERE intent_id = 'intent'")
        .bind::<Text, _>(token_receipt.to_string())
        .execute(&mut connection)
        .unwrap();
    assert_eq!(free_shares(&wal, pool()).unwrap(), 200u8);
}

#[test]
fn an_unreadable_result_with_only_a_token_payout_request_does_not_reserve_the_pool() {
    let (file, wal) = journal();
    let mut connection = diesel::SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
    insert_result(&mut connection, "1", ResultStatus::OperatorRequired, "{ unreadable");
    let request = serde_json::json!({
        "liquidation": {"collateral_pool_id": pool(), "collateral_share_receiver": null},
    });
    insert_intent(&mut connection, &request, None);

    assert_eq!(free_shares(&wal, pool()).unwrap(), 200u8);
}

#[test]
fn unreadable_share_payouts_reserve_only_the_matching_position() {
    for status in [ResultStatus::Unresumable, ResultStatus::OperatorRequired] {
        let (file, wal) = journal();
        let mut connection = diesel::SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
        insert_result(&mut connection, "1", status, "{ unreadable");
        let request = serde_json::json!({
            "liquidation": {
                "collateral_pool_id": pool(),
                "collateral_share_receiver": Principal::from_slice(&[1]),
            },
        });
        insert_intent(&mut connection, &request, None);

        assert!(free_shares(&wal, pool()).is_err());
        assert_eq!(free_shares(&wal, Principal::from_slice(&[99])).unwrap(), 200u8);
        let other_profile = SupplyPositionKey {
            profile: Principal::anonymous(),
            pool: pool(),
        };
        assert_eq!(
            wal.withdrawal_capacity(&wal.position_checkpoint(other_profile).unwrap(), &position())
                .unwrap()
                .available_shares(),
            &200u8
        );
    }
}

#[test]
fn unreadable_venue_metadata_protects_only_the_holding_pool() {
    let (file, wal) = journal();
    let mut connection = diesel::SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
    let holding = ShareHolding::new(Principal::from_slice(&[1]), pool(), Nat::from(100u8), 0);
    let metadata = serde_json::json!({"share_holding": holding, "meta_v2": "unknown venue state"});
    insert_result(&mut connection, "1", ResultStatus::Unresumable, &metadata.to_string());

    assert!(free_shares(&wal, pool()).is_err());
    assert_eq!(free_shares(&wal, Principal::from_slice(&[99])).unwrap(), 200u8);
}

#[test]
fn unscoped_history_does_not_freeze_live_positions() {
    let (file, wal) = journal();
    let mut connection = diesel::SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
    insert_result(&mut connection, "1", ResultStatus::Succeeded, "{ unreadable");
    assert_eq!(free_shares(&wal, pool()).unwrap(), 200u8);
    for (id, status) in [("2", ResultStatus::Unresumable), ("3", ResultStatus::OperatorRequired)] {
        insert_result(&mut connection, id, status, "{ unreadable");
        assert_eq!(free_shares(&wal, pool()).unwrap(), 200u8);
        assert_eq!(free_shares(&wal, Principal::from_slice(&[99])).unwrap(), 200u8);
    }
}

#[test]
fn recovered_scope_keeps_other_pools_open_after_a_restart() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    let mut connection = diesel::SqliteConnection::establish(path).unwrap();
    insert_result(&mut connection, "1", ResultStatus::Unresumable, "{ unreadable");
    insert_result(
        &mut connection,
        "2",
        ResultStatus::OperatorRequired,
        r#"{"unknown_version": 1}"#,
    );
    let row = wal.unscoped_holding_after(0).unwrap().unwrap();
    assert_eq!(row.liq_id, "1");
    assert_eq!(wal.unscoped_holding_after(row.cursor).unwrap().unwrap().liq_id, "2");
    wal.record_holding_scope(
        "1",
        HoldingScope::Shares {
            pool: pool(),
            profile: Principal::from_slice(&[1]),
        },
    )
    .unwrap();
    wal.reconcile_holding_scope("2", HoldingScope::NoShares, "Lending payout receipt")
        .unwrap();
    assert!(
        wal.reconcile_holding_scope("2", HoldingScope::NoShares, "different evidence")
            .is_err()
    );
    drop(wal);

    let reopened = SqliteWalStore::new(path).unwrap();
    assert!(reopened.unscoped_holding_after(0).unwrap().is_none());
    assert!(free_shares(&reopened, pool()).is_err());
    assert_eq!(free_shares(&reopened, Principal::from_slice(&[99])).unwrap(), 200u8);
}

#[test]
fn read_only_clients_cannot_create_or_update_operations() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    let op = save_new(&wal, request());
    let reader = SqliteWalStore::new_read_only_with_busy_timeout(path, 1000).unwrap();
    assert_eq!(reader.recent_supply_operations().unwrap().len(), 1);
    assert!(reader.save_supply_operation(&op).is_err());
    assert!(
        reader
            .insert_supply_operation(request(), op.owner, op.lending_canister, op.ic_url)
            .is_err()
    );
}

#[test]
fn unfinished_operations_stay_visible_after_the_recent_history_window() {
    let (_file, wal) = journal();
    let unfinished = save_new(&wal, request());
    for _ in 0..25 {
        let mut next = request();
        next.pool = Principal::from_slice(&[99]);
        let mut completed = save_new(&wal, next);
        completed.phase = SupplyPhase::Completed {
            receipt: "confirmed".into(),
        };
        wal.save_supply_operation(&completed).unwrap();
    }
    let visible = wal.recent_supply_operations().unwrap();
    assert_eq!(visible.len(), 21);
    assert!(
        visible
            .iter()
            .any(|op| op.request.id == unfinished.request.id && op.active())
    );
}

#[test]
fn a_pool_accepts_a_second_request_only_after_the_first_operation_is_terminal() {
    let (_file, wal) = journal();
    let mut first = save_new(&wal, request());
    let second = request();

    use super::super::commands::storage_error;
    let error = wal
        .insert_supply_operation(
            second.clone(),
            first.owner,
            first.lending_canister,
            first.ic_url.clone(),
        )
        .unwrap_err();
    assert!(matches!(storage_error(error), SupplyError::Busy));
    assert!(matches!(
        storage_error(anyhow::anyhow!("disk full")),
        SupplyError::Storage(_)
    ));
    assert_eq!(wal.active_supply_operations().unwrap().len(), 1);

    first.phase = SupplyPhase::Completed {
        receipt: "confirmed".into(),
    };
    wal.save_supply_operation(&first).unwrap();
    let saved = save_new(&wal, second.clone());
    assert_eq!(saved.request, second);
    assert_eq!(wal.active_supply_operations().unwrap().len(), 1);
}

#[test]
fn a_read_only_old_database_has_empty_supply_history_until_local_initialization() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    drop(wal);
    let mut connection = diesel::SqliteConnection::establish(path).unwrap();
    connection.batch_execute("DROP TABLE supply_operations").unwrap();
    drop(connection);
    let read_only = SqliteWalStore::new_read_only_with_busy_timeout(path, 1000).unwrap();
    assert!(read_only.recent_supply_operations().unwrap().is_empty());
    drop(read_only);
    let writable = SqliteWalStore::new(path).unwrap();
    let operation = save_new(&writable, request());
    assert_eq!(
        writable.recent_supply_operations().unwrap()[0].request.id,
        operation.request.id
    );
}

#[test]
fn history_includes_a_tracked_operation_that_finishes_outside_the_recent_window() {
    let (_file, wal) = journal();
    let mut tracked = save_new(&wal, request());
    for index in 0..25 {
        let mut newer = save_new(
            &wal,
            SupplyRequest {
                pool: Principal::from_slice(&[100 + index]),
                ..request()
            },
        );
        newer.phase = SupplyPhase::Completed {
            receipt: index.to_string(),
        };
        wal.save_supply_operation(&newer).unwrap();
    }
    tracked.phase = SupplyPhase::Completed { receipt: "42".into() };
    wal.save_supply_operation(&tracked).unwrap();

    assert!(
        !wal.recent_supply_operations()
            .unwrap()
            .iter()
            .any(|op| op.request.id == tracked.request.id)
    );
    let history = wal.supply_history(&[tracked.request.id.clone()]).unwrap();
    assert!(
        history
            .iter()
            .any(|op| op.request.id == tracked.request.id && !op.active())
    );
}

#[test]
fn a_capped_refill_can_still_send_after_interest_accrues() {
    use crate::liquidation::supply_service::deposit::RefillCapacity;
    use liquidium_pipeline_core::ray_math::RAY;

    let capacity = |supply: u32| RefillCapacity::new(false, &RAY.into(), &supply.into(), Some(&1000u32.into()));
    let fee = Nat::from(5u8);
    let transfer = capacity(900).unwrap().transfer(&120u8.into(), &fee).unwrap();
    assert_eq!(transfer, 104u8);
    let net = transfer - fee;
    assert!(capacity(901).unwrap().fits(&net));
    assert!(!capacity(902).unwrap().fits(&net));
    assert!(capacity(1000).is_none());
    assert!(capacity(1001).is_none());
    assert!(RefillCapacity::new(true, &RAY.into(), &0u8.into(), None).is_none());
}

#[test]
fn a_refill_must_cover_both_fees_and_mint_shares() {
    use crate::liquidation::supply_service::deposit::RefillCapacity;
    use liquidium_pipeline_core::ray_math::RAY;

    let fee = Nat::from(5u8);
    let room = RefillCapacity::new(false, &0u8.into(), &0u8.into(), None).unwrap();
    assert_eq!(room.transfer(&40u8.into(), &fee), Some(35u8.into()));
    assert_eq!(room.transfer(&10u8.into(), &fee), None);
    let high_index = RefillCapacity::new(false, &(RAY * 2).into(), &0u8.into(), None).unwrap();
    assert_eq!(high_index.transfer(&11u8.into(), &fee), None);
    assert_eq!(high_index.transfer(&12u8.into(), &fee), Some(7u8.into()));
}

#[test]
fn fresh_positions_reflect_external_deposits_and_withdrawals_while_a_claim_is_pending() {
    let (_file, wal) = journal();
    let key = key(pool());
    let before = wal.position_checkpoint(key).unwrap();
    let free = |shares: u32| {
        let observed = SharePosition {
            shares: shares.into(),
            ..position()
        };
        let quote = wal.funding_position_snapshot(key, observed.clone()).unwrap();
        assert_eq!(
            &quote.shares,
            wal.withdrawal_capacity(&wal.position_checkpoint(key).unwrap(), &observed)
                .unwrap()
                .available_shares()
        );
        quote.shares
    };
    let mut req = request();
    req.action = SupplyAction::Withdraw;
    let mut withdrawal = save_new(&wal, req);
    withdrawal.withdrawal_claim = Some((key.profile, 30u8.into()));
    withdrawal.withdrawal_ingress = Some(ic_agent::RequestId::new(&[2; 32]));
    withdrawal.phase = SupplyPhase::Withdrawing {
        profile: key.profile,
        shares_before: Some(200u8.into()),
        amount: 30u8.into(),
        expiry: 100,
    };
    wal.save_withdrawal(&withdrawal, &before).unwrap();
    wal.save_supply_operation(&withdrawal).unwrap();
    assert_eq!(free(100), 70u8);
    assert_eq!(free(101), 71u8);
    assert_eq!(free(20), 0u8);
    withdrawal.park("no reply");
    wal.save_supply_operation(&withdrawal).unwrap();
    assert_eq!(free(60), 30u8);
    let stale = withdrawal.clone();
    let later = ic_agent::RequestId::new(&[8; 32]);
    wal.track_withdrawal(later, key.profile, key.pool, withdrawal.owner, 110)
        .unwrap();
    let attribution = || {
        wal.withdrawal_attribution(&later, key, withdrawal.owner, 90, "later")
            .unwrap()
    };
    assert_eq!(attribution(), WithdrawalAttribution::Uncertain);
    withdrawal.phase = SupplyPhase::Rejected {
        reason: "refused".into(),
    };
    wal.save_supply_operation(&withdrawal).unwrap();
    assert_eq!(free(60), 60u8);
    assert_eq!(attribution(), WithdrawalAttribution::Unique);
    assert!(wal.save_supply_operation(&stale).is_err());
    assert!(
        !wal.matches_withdrawal(
            &withdrawal.withdrawal_ingress.unwrap(),
            key,
            withdrawal.owner,
            100,
            &crate::persistance::WithdrawalNetwork::test(),
        )
        .unwrap()
    );
}

#[test]
fn outflows_are_unique_only_within_the_saved_network_and_lending_canister() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    let mut conn = diesel::SqliteConnection::establish(path).unwrap();
    let key = key(pool());
    let owner = Principal::anonymous();
    let first = ic_agent::RequestId::new(&[1; 32]);
    wal.track_withdrawal(first, key.profile, key.pool, owner, 1_000)
        .unwrap();
    conn.batch_execute(
        "DROP INDEX idx_network_withdrawal_outflow;
         CREATE UNIQUE INDEX idx_withdrawal_outflow ON withdrawal_attempts(pool, outflow_id);
         UPDATE withdrawal_attempts SET outflow_id = 'paid';",
    )
    .unwrap();
    drop(wal);
    let wal = SqliteWalStore::new(path).unwrap();
    let network = crate::persistance::WithdrawalNetwork::test();
    let lending = network.lending_canister.to_text();
    let url = network.ic_url.as_str();
    let alias = format!("{url}/");
    for (n, ic_url, canister, same_network) in [
        (2, "https://other.invalid", lending.as_str(), false),
        (3, url, "aaaaa-aa", false),
        (4, alias.as_str(), lending.as_str(), true),
    ] {
        let id = ic_agent::RequestId::new(&[n; 32]);
        wal.track_withdrawal(id, key.profile, key.pool, owner, 1_000).unwrap();
        diesel::sql_query("UPDATE withdrawal_attempts SET ic_url = ?, lending_canister = ? WHERE request_id = ?")
            .bind::<Text, _>(ic_url)
            .bind::<Text, _>(canister)
            .bind::<Text, _>(id.to_string())
            .execute(&mut conn)
            .unwrap();
        let attribution = wal.withdrawal_attribution(&id, key, owner, 999, "paid").unwrap();
        let saved = diesel::sql_query("UPDATE withdrawal_attempts SET outflow_id = 'paid' WHERE request_id = ?")
            .bind::<Text, _>(id.to_string())
            .execute(&mut conn);
        if same_network {
            assert_eq!(attribution, WithdrawalAttribution::AssignedElsewhere);
            assert!(saved.is_err());
        } else {
            assert_eq!(attribution, WithdrawalAttribution::Unique);
            assert_eq!(saved.unwrap(), 1);
        }
    }
}

#[test]
fn an_earlier_withdrawal_cannot_prove_a_later_attempt() {
    use crate::liquidation::supply_reservations::SupplyPositionKey;
    let (_file, wal) = journal();
    let key = SupplyPositionKey {
        profile: pool(),
        pool: pool(),
    };
    let first = ic_agent::RequestId::new(&[1; 32]);
    let second = ic_agent::RequestId::new(&[2; 32]);
    let owner = Principal::anonymous();
    wal.track_withdrawal(first, key.profile, key.pool, owner, 1_000)
        .unwrap();
    wal.track_withdrawal(second, key.profile, key.pool, owner, 2_000)
        .unwrap();
    let network = crate::persistance::WithdrawalNetwork::test();
    assert!(wal.matches_withdrawal(&first, key, owner, 1_000, &network).unwrap());
    assert!(!wal.matches_withdrawal(&first, key, owner, 2_000, &network).unwrap());
    assert!(!wal.matches_withdrawal(&first, key, pool(), 1_000, &network).unwrap());
    assert_eq!(
        wal.withdrawal_attribution(&first, key, owner, 999, "outflow").unwrap(),
        WithdrawalAttribution::Unique
    );
    assert_eq!(
        wal.withdrawal_attribution(&second, key, owner, 999, "outflow").unwrap(),
        WithdrawalAttribution::Uncertain
    );
    assert_eq!(
        wal.withdrawal_attribution(&second, key, owner, 1_999, "outflow")
            .unwrap(),
        WithdrawalAttribution::Unique
    );
    wal.track_withdrawal(ic_agent::RequestId::new(&[3; 32]), key.profile, key.pool, owner, 2_419)
        .unwrap();
    assert_eq!(
        wal.withdrawal_attribution(&second, key, owner, 1_999, "outflow")
            .unwrap(),
        WithdrawalAttribution::Uncertain
    );
}

#[test]
fn a_settled_withdrawal_invalidates_a_concurrent_read_and_releases_the_claim() {
    let (_file, wal) = journal();
    let key = key(pool());
    let before = wal.position_checkpoint(key).unwrap();
    let mut op = save_new(
        &wal,
        SupplyRequest {
            action: SupplyAction::Withdraw,
            ..request()
        },
    );
    op.phase = SupplyPhase::Withdrawing {
        profile: key.profile,
        shares_before: Some(100u8.into()),
        amount: 40u8.into(),
        expiry: 1_000,
    };
    op.token = Some(ChainToken::Icp {
        ledger: pool(),
        symbol: "T".into(),
        decimals: 8,
        fee: 1u8.into(),
    });
    op.withdrawal_claim = Some((key.profile, 40u8.into()));
    let network = crate::persistance::WithdrawalNetwork {
        ic_url: op.ic_url.clone(),
        lending_canister: op.lending_canister,
    };
    let first = ic_agent::RequestId::new(&[3; 32]);
    op.withdrawal_ingress = Some(first);
    wal.save_withdrawal(&op, &before).unwrap();
    assert_eq!(free_shares(&wal, pool()).unwrap(), 160u8);
    let stale = wal.position_checkpoint(key).unwrap();
    let pending = op.clone();
    let other_url = crate::persistance::WithdrawalNetwork {
        ic_url: "https://other.invalid".into(),
        ..network.clone()
    };
    let other_lending = crate::persistance::WithdrawalNetwork {
        lending_canister: Principal::anonymous(),
        ..network.clone()
    };
    assert!(wal.matches_withdrawal(&first, key, op.owner, 1_000, &network).unwrap());
    for foreign in [&other_url, &other_lending] {
        assert!(wal.matches_withdrawal(&first, key, op.owner, 1_000, foreign).is_err());
    }
    for (outflow, amount) in [("", 40u8), ("paid", 0), ("paid", 41), ("paid", 37)] {
        super::super::SupplyOperations::apply_withdrawal(
            &mut op,
            Ok(crate::liquidation::share_position_adapter::WithdrawAccepted {
                outflow_id: outflow.into(),
                amount: amount.into(),
                accepted_at: Some(999),
            }),
        );
        if amount != 37 {
            assert!(op.active());
            assert!(wal.due_checks(&network, i64::MAX).unwrap().is_empty());
        }
    }
    assert_eq!(op.status(), "accepted");
    assert!(!op.active());
    assert!(matches!(&op.phase, SupplyPhase::Accepted { withdrawal } if withdrawal.amount == 37u8));
    let mut wrong = op.clone();
    wrong.withdrawal_ingress = None;
    assert!(wal.save_supply_operation(&wrong).is_err());
    assert_eq!(free_shares(&wal, pool()).unwrap(), 160u8);
    wal.save_supply_operation(&op).unwrap();
    assert!(wal.save_supply_operation(&pending).is_err());
    let wal = SqliteWalStore::new(_file.path().to_str().unwrap()).unwrap();
    assert!(wal.due_checks(&network, 1058).unwrap().is_empty());
    assert!(wal.due_checks(&other_url, i64::MAX).unwrap().is_empty());
    assert!(wal.due_checks(&other_lending, i64::MAX).unwrap().is_empty());
    let alias = crate::persistance::WithdrawalNetwork {
        ic_url: format!("{}/", network.ic_url),
        ..network.clone()
    };
    assert!(wal.matches_withdrawal(&first, key, op.owner, 1_000, &alias).unwrap());
    let checks = wal.due_checks(&alias, 1059).unwrap();
    assert_eq!(checks.len(), 1);
    assert_eq!(checks[0].outflow_id, "paid");
    assert!(
        wal.finish_check(
            &checks[0],
            &crate::persistance::supply_records::recovery::CheckResult::Done
        )
        .unwrap()
    );
    wal.save_supply_operation(&op).unwrap();
    assert!(wal.due_checks(&network, i64::MAX).unwrap().is_empty());
    assert_ne!(wal.position_checkpoint(key).unwrap(), stale);
    assert_eq!(free_shares(&wal, pool()).unwrap(), 200u8);
    let mut next = save_new(
        &wal,
        SupplyRequest {
            action: SupplyAction::Withdraw,
            ..request()
        },
    );
    next.phase = SupplyPhase::Withdrawing {
        profile: key.profile,
        shares_before: Some(100u8.into()),
        amount: 80u8.into(),
        expiry: 1_000,
    };
    next.withdrawal_claim = Some((key.profile, 80u8.into()));
    next.withdrawal_ingress = Some(ic_agent::RequestId::new(&[4; 32]));
    assert!(wal.save_withdrawal(&next, &stale).is_err());
    let another = ic_agent::RequestId::new(&[5; 32]);
    wal.track_withdrawal(another, key.profile, key.pool, op.owner, 1000)
        .unwrap();
    assert_eq!(
        wal.withdrawal_attribution(&another, key, op.owner, 999, "paid")
            .unwrap(),
        WithdrawalAttribution::AssignedElsewhere
    );
    assert!(matches!(
        wal.supply_operation(&next.request.id).unwrap().unwrap().phase,
        SupplyPhase::Queued
    ));
}
