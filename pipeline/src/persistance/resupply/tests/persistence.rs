use candid::{Nat, Principal};
use diesel::connection::SimpleConnection;
use liquidium_pipeline_core::outbound::{MockOutboundSender, PreparedSend, SendOutcome};
use tempfile::NamedTempFile;

use crate::{
    finalizers::finalizer::FinalizerResult,
    liquidation::{
        funding_policy::SelectedFunding, resupply_proceeds::confirmed_debt_proceeds, share_position_adapter::ledger_of,
        supply_service::{SupplyOperation, SupplyPhase, send_deposit_funding},
    },
    persistance::{
        LiqMetaWrapper, LiqResultRecord, LiquidationIntentStore, ResultStatus, WalProfitSnapshot, WalStore,
        liquidation_intake::tests::receipt,
        main_transfers::{MainWalletHold, MainWithdrawal, MainWithdrawalResolution, tests::send},
    },
    utils::now_ts,
};

use super::{DebtProceeds, SqliteWalStore};

fn store(file: &NamedTempFile) -> SqliteWalStore {
    SqliteWalStore::new(file.path().to_str().unwrap()).unwrap()
}

async fn ready(store: &SqliteWalStore, amount: u64) -> DebtProceeds {
    let mut receipt = receipt(42);
    let profile = Principal::self_authenticating(b"resupply profile");
    receipt.request.funding = SelectedFunding::Supply { profile };
    receipt.liquidation_result.as_mut().unwrap().amounts.collateral_received = amount.into();
    let proceeds = confirmed_debt_proceeds(&receipt, &FinalizerResult::finished_without_swap(None, None)).unwrap();
    let mut meta = LiqMetaWrapper::new(receipt);
    meta.profit_snapshot = Some(WalProfitSnapshot {
        expected_profit_raw: "100000".into(),
        realized_profit_raw: Some("80000".into()),
        debt_symbol: "ICP".into(),
        debt_decimals: 8,
        updated_at: 1,
    });
    store
        .upsert_result(LiqResultRecord {
            id: "42".into(),
            status: ResultStatus::InFlight,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: 0,
            updated_at: 0,
            meta_json: serde_json::to_string(&meta).unwrap(),
        })
        .await
        .unwrap();
    proceeds
}

async fn prepared_resupply(store: &SqliteWalStore) -> (DebtProceeds, SupplyOperation, PreparedSend) {
    let proceeds = ready(store, 100_000).await;
    store.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let deposit = store.queued_resupply().unwrap().pop().unwrap();
    store
        .start_resupply(deposit, Principal::management_canister(), "https://icp0.io")
        .unwrap();
    let mut operation = store.active_supply_operations().unwrap().pop().unwrap();
    let prepared = PreparedSend {
        sender: "icp".into(),
        identity: "12345".into(),
        payload: "original transfer".into(),
        replay_safe: true,
    };
    operation.token = Some(proceeds.token.clone());
    operation.phase = SupplyPhase::Funding {
        prepared: prepared.clone(),
        profile: proceeds.profile,
        source_account: proceeds.owner.into(),
    };
    store.save_supply_operation(&operation).unwrap();
    (proceeds, operation, prepared)
}

#[tokio::test]
async fn finalization_and_proceeds_commit_together() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 100_000).await;
    store.get_conn().unwrap().batch_execute(
        "CREATE TRIGGER refuse_refill BEFORE UPDATE OF resupply_json ON liquidation_results BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
    ).unwrap();
    assert!(store.finish_with_resupply("42", proceeds.clone()).await.is_err());
    assert_eq!(
        store.get_result("42").await.unwrap().unwrap().status,
        ResultStatus::InFlight
    );
    store
        .get_conn()
        .unwrap()
        .batch_execute("DROP TRIGGER refuse_refill")
        .unwrap();
    store.finish_with_resupply("42", proceeds).await.unwrap();
    assert_eq!(
        store.get_result("42").await.unwrap().unwrap().status,
        ResultStatus::Succeeded
    );
    assert_eq!(store.queued_resupply().unwrap().len(), 1);
}

#[tokio::test]
async fn replay_refusal_after_a_timeout_and_restart_keeps_resupply_reserved() {
    let file = NamedTempFile::new().unwrap();
    let original = store(&file);
    let (proceeds, mut operation, prepared) = prepared_resupply(&original).await;
    let mut sender = MockOutboundSender::new();
    sender
        .expect_submit()
        .withf({
            let prepared = prepared.clone();
            move |request| request == &prepared
        })
        .once()
        .returning(|_| SendOutcome::Open {
            reason: "ledger timed out".into(),
        });
    send_deposit_funding(&original, &mut operation, &sender, vec![3; 32])
        .await
        .unwrap();

    // Reopens without saving the result to exercise a restart during the first attempt.
    drop(original);
    let reopened = store(&file);
    let mut operation = reopened.supply_operation(&operation.request.id).unwrap().unwrap();
    let mut sender = MockOutboundSender::new();
    sender
        .expect_settle()
        .withf(move |request| request == &prepared)
        .once()
        .returning(|_| SendOutcome::NeverLanded {
            reason: "ledger refused the replay".into(),
        });
    send_deposit_funding(&reopened, &mut operation, &sender, vec![3; 32])
        .await
        .unwrap();
    reopened.save_supply_operation(&operation).unwrap();

    assert!(matches!(operation.phase, SupplyPhase::Funding { .. }));
    assert!(reopened.supply_pool_busy(proceeds.pool).unwrap());
    assert_eq!(
        reopened
            .reserved_resupply_proceeds(ledger_of(&proceeds.token).unwrap(), proceeds.owner, None)
            .unwrap(),
        proceeds.received,
    );
}

#[tokio::test]
async fn definite_first_send_refusal_releases_resupply_reservations() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let (proceeds, mut operation, prepared) = prepared_resupply(&store).await;
    let mut sender = MockOutboundSender::new();
    sender
        .expect_submit()
        .withf(move |request| request == &prepared)
        .once()
        .returning(|_| SendOutcome::NeverLanded {
            reason: "ledger refused the first send".into(),
        });
    send_deposit_funding(&store, &mut operation, &sender, vec![3; 32])
        .await
        .unwrap();
    store.save_supply_operation(&operation).unwrap();

    assert!(matches!(operation.phase, SupplyPhase::Rejected { .. }));
    assert!(!store.supply_pool_busy(proceeds.pool).unwrap());
    assert_eq!(
        store
            .reserved_resupply_proceeds(ledger_of(&proceeds.token).unwrap(), proceeds.owner, None)
            .unwrap(),
        0u8,
    );
}

#[tokio::test]
async fn preserves_one_refill_and_applies_its_fees_once_after_credit() {
    let file = NamedTempFile::new().unwrap();
    let first = store(&file);
    let proceeds = ready(&first, 100_000).await;
    first.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let next = store(&file);
    next.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let reserved = |store: &SqliteWalStore| {
        store
            .reserved_resupply_proceeds(ledger_of(&proceeds.token).unwrap(), proceeds.owner, None)
            .unwrap()
    };
    assert_eq!(reserved(&next), Nat::from(100_000u64));

    let wallet = receipt(77).request;
    assert!(next.create_submitting("spend-reserved", &wallet).await.is_err());
    let deposit = next.queued_resupply().unwrap().pop().unwrap();
    next.start_resupply(deposit.clone(), Principal::management_canister(), "https://icp0.io")
        .unwrap();
    next.start_resupply(deposit, Principal::management_canister(), "https://icp0.io")
        .unwrap();
    assert!(next.queued_resupply().unwrap().is_empty());
    let mut operations = next.active_supply_operations().unwrap();
    assert_eq!(operations.len(), 1);
    let mut operation = operations.pop().unwrap();
    operation.phase = SupplyPhase::Completed {
        receipt: "confirmed credit".into(),
    };
    next.save_supply_operation(&operation).unwrap();
    next.save_supply_operation(&operation).unwrap();

    let reopened = store(&file);
    reopened.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    assert!(reopened.queued_resupply().unwrap().is_empty());
    assert!(reopened.active_supply_operations().unwrap().is_empty());
    operation.phase = SupplyPhase::Queued;
    assert!(reopened.save_supply_operation(&operation).is_err());
    assert_eq!(reserved(&reopened), Nat::from(0u8));
    let saved = next.get_result("42").await.unwrap().unwrap();
    let meta: LiqMetaWrapper = serde_json::from_str(&saved.meta_json).unwrap();
    assert_eq!(
        meta.profit_snapshot.unwrap().realized_profit_raw.as_deref(),
        Some("60000")
    );

    let csv = NamedTempFile::new().unwrap();
    let exporter = crate::stages::export::ExportStage {
        path: csv.path().to_str().unwrap().into(),
    };
    std::fs::write(
        csv.path(),
        concat!(
            "status,swapper,expected_profit,realized_profit,liquidation_tx_id,swap_tx_id,pay_chain,pay_symbol,",
            "pay_amount,receive_chain,receive_symbol,receive_amount,price,slippage,swap_ts\n",
            "Success,,100000,80000,tx,,,,,,ICP,,,,\n"
        ),
    )
    .unwrap();
    exporter.export_refill_fees(&next).unwrap();
    exporter.export_refill_fees(&store(&file)).unwrap();
    let rows = csv::Reader::from_path(csv.path())
        .unwrap()
        .records()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(&rows[1][0], "ResupplyFee");
    assert_eq!(&rows[1][3], "-20000");
    assert_eq!(&rows[1][4], "resupply:42");
    assert_eq!(&rows[1][10], "ICP");
}

#[tokio::test]
async fn keeps_proceeds_too_small_to_pay_both_fees_in_the_wallet() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 20_000).await;
    store.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    assert!(store.queued_resupply().unwrap().is_empty());
    assert_eq!(
        store
            .reserved_resupply_proceeds(ledger_of(&proceeds.token).unwrap(), proceeds.owner, None)
            .unwrap(),
        Nat::from(0u8)
    );
    assert!(confirmed_debt_proceeds(&receipt(42), &FinalizerResult::finished_without_swap(None, None)).is_none());
}

#[tokio::test]
async fn withdrawal_admission_protects_new_resupply_proceeds_and_persists_the_exact_send() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 100_000).await;
    let ledger = ledger_of(&proceeds.token).unwrap();
    let mut withdrawal = MainWithdrawal {
        id: "withdrawal".into(),
        owner: proceeds.owner,
        ledger,
        lending: Principal::management_canister(),
        network: "https://icp0.io".into(),
        created_at: now_ts(),
        prepared: None,
        approval: None,
        balance_before: None,
        transfer_ingress: None,
    };
    store.finish_with_resupply("42", proceeds).await.unwrap();
    let funds = crate::liquidation::funding_policy::MainFunds::preview(
        &store,
        withdrawal.owner,
        withdrawal.ledger,
        150_000u32.into(),
    )
    .unwrap();
    withdrawal.prepared = Some(send(ledger, 50_000));
    let error = store.prepare_main_withdrawal(&withdrawal, &funds).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<MainWalletHold>(),
        Some(MainWalletHold::Insufficient { .. })
    ));
    assert!(store.pending_main_withdrawals().unwrap().is_empty());
    withdrawal.prepared = Some(send(ledger, 49_999));
    store.prepare_main_withdrawal(&withdrawal, &funds).unwrap();

    let reopened = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let queued = reopened.queued_resupply().unwrap().pop().unwrap();
    reopened
        .start_resupply(queued, withdrawal.lending, &withdrawal.network)
        .unwrap();
    assert_eq!(reopened.active_supply_operations().unwrap().len(), 1);
    assert_eq!(
        reopened.pending_main_withdrawals().unwrap().pop().unwrap().prepared,
        withdrawal.prepared
    );
    let error = reopened
        .create_submitting("wallet", &receipt(77).request)
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<MainWalletHold>(),
        Some(MainWalletHold::Withdrawal(_))
    ));
}

#[tokio::test]
async fn confirmed_resupply_transfer_releases_the_wallet_while_credit_is_pending() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 100_000).await;
    store.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let queued = store.queued_resupply().unwrap().pop().unwrap();
    store
        .start_resupply(queued, Principal::management_canister(), "https://icp0.io")
        .unwrap();
    let mut operation = store.active_supply_operations().unwrap().pop().unwrap();
    operation.phase = SupplyPhase::Crediting {
        profile: proceeds.profile,
        transfer: "credit pending".into(),
        subaccount: vec![0; 32],
    };
    store.save_supply_operation(&operation).unwrap();

    assert_eq!(store.active_supply_operations().unwrap().len(), 1);
    assert_eq!(
        store
            .reserved_resupply_proceeds(ledger_of(&proceeds.token).unwrap(), proceeds.owner, None)
            .unwrap(),
        0u8
    );
    store.create_submitting("wallet", &receipt(77).request).await.unwrap();
}

#[tokio::test]
async fn a_capped_refill_releases_excess_proceeds_when_its_transfer_is_prepared() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let (proceeds, mut operation, _) = prepared_resupply(&store).await;
    operation.resupply_wallet_debit = Some(60_000u32.into());
    store.save_supply_operation(&operation).unwrap();
    assert_eq!(
        store
            .reserved_resupply_proceeds(ledger_of(&proceeds.token).unwrap(), proceeds.owner, None)
            .unwrap(),
        Nat::from(60_000u32)
    );
}

#[test]
fn operator_resolution_releases_main_and_keeps_the_saved_evidence() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let mut withdrawal = MainWithdrawal {
        id: "operator".into(),
        owner: Principal::from_slice(&[42]),
        ledger: Principal::from_slice(&[11]),
        lending: Principal::management_canister(),
        network: "https://icp0.io".into(),
        created_at: now_ts(),
        prepared: None,
        approval: None,
        balance_before: None,
        transfer_ingress: None,
    };
    let funds = crate::liquidation::funding_policy::MainFunds::preview(
        &store,
        withdrawal.owner,
        withdrawal.ledger,
        100u32.into(),
    )
    .unwrap();
    withdrawal.prepared = Some(send(withdrawal.ledger, 99));
    store.prepare_main_withdrawal(&withdrawal, &funds).unwrap();
    store
        .resolve_main_withdrawal(&withdrawal.id, MainWithdrawalResolution::Landed { block: 6 })
        .unwrap();
    assert!(store.prepared_main_withdrawal("operator").unwrap().is_none());
    assert!(
        store
            .resolve_main_withdrawal(&withdrawal.id, MainWithdrawalResolution::Landed { block: 7 })
            .is_err()
    );
    assert!(store.pending_main_withdrawals().unwrap().is_empty());
}

#[tokio::test]
async fn a_refill_invalidates_a_balance_read_started_before_its_debit() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let (proceeds, mut operation, _) = prepared_resupply(&store).await;
    let ledger = ledger_of(&proceeds.token).unwrap();
    let before =
        crate::liquidation::funding_policy::MainFunds::preview(&store, proceeds.owner, ledger, 200_000u32.into())
            .unwrap();
    operation.phase = SupplyPhase::Crediting {
        profile: proceeds.profile,
        transfer: "42".into(),
        subaccount: vec![0; 32],
    };
    store.save_supply_operation(&operation).unwrap();
    let after = store.main_obligations(proceeds.owner, ledger).unwrap();
    assert!(before.check(proceeds.owner, ledger, &after, &1u8.into()).is_err());
}
