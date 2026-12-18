use candid::{Nat, Principal};
use diesel::connection::SimpleConnection;
use liquidium_pipeline_core::outbound::{MockOutboundSender, PreparedSend, SendOutcome};
use tempfile::NamedTempFile;

use crate::{
    accounting::wallet::{Wallet, WalletFunds, WalletJournal},
    finalizers::finalizer::FinalizerResult,
    liquidation::{
        funding_policy::SelectedFunding, resupply_proceeds::confirmed_debt_proceeds, share_position_adapter::ledger_of,
        supply_service::{SupplyOperation, SupplyPhase, send_deposit_funding},
    },
    persistance::{
        LiqMetaWrapper, LiqResultRecord, LiquidationIntentStore, ResultStatus, WalProfitSnapshot, WalStore,
        liquidation_intake::tests::receipt,
        main_transfers::{
            WalletHold, MainWithdrawal, MainWithdrawalResolution,
            tests::{send, withdrawal},
        },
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
    receipt.request.liquidation.receiver_address = Principal::from_slice(&[21]);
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

async fn refill_funds(store: &SqliteWalStore, proceeds: &DebtProceeds, balance: u64) -> WalletFunds {
    let owner = proceeds.owner;
    let ledger = ledger_of(&proceeds.token).unwrap();
    let mut agent = liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent::new();
    agent
        .expect_call_update::<Nat>()
        .once()
        .return_once(move |target, method, args| {
            assert_eq!((*target, method), (ledger, "icrc1_balance_of"));
            let account: icrc_ledger_types::icrc1::account::Account = candid::decode_one(&args).unwrap();
            assert_eq!(account, owner.into());
            Ok(balance.into())
        });
    WalletFunds::read(store, &agent, Wallet::Resupply(owner), ledger)
        .await
        .unwrap()
}

async fn candidate(
    store: &SqliteWalStore,
    deposit: super::ResupplyDeposit,
    debit: u32,
    balance: u64,
) -> SupplyOperation {
    let proceeds = deposit.proceeds.clone();
    let mut operation = deposit.into_operation(
        Principal::anonymous(),
        Principal::management_canister(),
        "https://icp0.io",
    );
    let mut prepared = send(ledger_of(&proceeds.token).unwrap(), debit - 1);
    let mut transfer = liquidium_pipeline_connectors::outbound::IcpSend::from_prepared(&prepared).unwrap();
    transfer.fee = Some(proceeds.token.fee());
    transfer.amount = Nat::from(debit) - proceeds.token.fee();
    prepared.payload = serde_json::to_string(&transfer).unwrap();
    operation.token = Some(proceeds.token.clone());
    operation.wallet_funds = Some(refill_funds(store, &proceeds, balance).await);
    operation.phase = SupplyPhase::Funding {
        prepared,
        profile: proceeds.profile,
        source_account: proceeds.owner.into(),
    };
    operation
}

async fn prepared_resupply(store: &SqliteWalStore) -> (DebtProceeds, SupplyOperation, PreparedSend) {
    let proceeds = ready(store, 100_000).await;
    store.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let deposit = store.queued_resupply().unwrap().pop().unwrap();
    let candidate = candidate(store, deposit, 100_000, 199_999).await;
    let funds = candidate.wallet_funds.clone();
    store.start_resupply(candidate).unwrap();
    let mut operation = store.active_supply_operations().unwrap().pop().unwrap();
    operation.wallet_funds = funds;
    let SupplyPhase::Funding { prepared, .. } = operation.phase.clone() else {
        panic!()
    };
    (proceeds, operation, prepared)
}

async fn enqueue_more(store: &SqliteWalStore, id: u128, proceeds: DebtProceeds) {
    let mut row = store.get_result("42").await.unwrap().unwrap();
    row.id = id.to_string();
    let mut meta: LiqMetaWrapper = serde_json::from_str(&row.meta_json).unwrap();
    let result = meta.receipt.liquidation_result.as_mut().unwrap();
    result.id = id;
    result.amounts.collateral_received = proceeds.received.clone();
    row.meta_json = serde_json::to_string(&meta).unwrap();
    store.upsert_result(row).await.unwrap();
    store.finish_with_resupply(&id.to_string(), proceeds).await.unwrap();
}

async fn realized_profit(store: &SqliteWalStore, id: &str) -> String {
    let row = store.get_result(id).await.unwrap().unwrap();
    let meta: LiqMetaWrapper = serde_json::from_str(&row.meta_json).unwrap();
    meta.profit_snapshot.unwrap().realized_profit_raw.unwrap()
}

fn complete(store: &SqliteWalStore) {
    let mut operation = store.active_supply_operations().unwrap().pop().unwrap();
    operation.phase = SupplyPhase::Completed {
        receipt: "confirmed".into(),
    };
    store.save_supply_operation(&operation).unwrap();
    store.save_supply_operation(&operation).unwrap();
}

fn fee_rows(file: &NamedTempFile) -> Vec<csv::StringRecord> {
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
    exporter.export_refill_fees(&store(file)).unwrap();
    exporter.export_refill_fees(&store(file)).unwrap();
    csv::Reader::from_path(csv.path())
        .unwrap()
        .records()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[tokio::test]
async fn partial_refills_resume_after_restart_without_another_liquidation() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let proceeds = ready(&db, 100_000).await;
    db.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let batch = db.queued_resupply().unwrap().pop().unwrap();
    db.start_resupply(candidate(&db, batch.clone(), 40_000, 100_000).await)
        .unwrap();
    complete(&db);
    drop(db);

    let db = store(&file);
    db.finish_with_resupply("42", proceeds).await.unwrap();
    assert!(db.start_resupply(candidate(&db, batch, 40_000, 60_000).await).is_err());
    let remaining = db.queued_resupply().unwrap().pop().unwrap();
    assert_eq!(remaining.proceeds.received, 60_000u64);
    db.start_resupply(candidate(&db, remaining, 60_000, 60_000).await)
        .unwrap();
    complete(&db);
    assert!(db.queued_resupply().unwrap().is_empty());
    assert_eq!(realized_profit(&db, "42").await, "40000");
    let rows = fee_rows(&file);
    assert_eq!(rows.len(), 3);
    assert_ne!(&rows[1][4], &rows[2][4]);
    for row in &rows[1..] {
        assert!(row[4].starts_with("resupply:42:"));
        assert_eq!(&row[3], "-20000");
    }
}

#[tokio::test]
async fn a_batch_combines_dust_and_charges_both_fees_atomically() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let mut proceeds = ready(&db, 20_000).await;
    db.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    proceeds.received = 10_000u64.into();
    enqueue_more(&db, 43, proceeds).await;
    let batch = db.queued_resupply().unwrap().pop().unwrap();
    assert_eq!(batch.proceeds.received, 30_000u64);
    db.start_resupply(candidate(&db, batch, 30_000, 30_000).await).unwrap();
    let mut operation = db.active_supply_operations().unwrap().pop().unwrap();
    operation.phase = SupplyPhase::Completed {
        receipt: "confirmed".into(),
    };
    db.get_conn()
        .unwrap()
        .batch_execute(
            "CREATE TRIGGER fail_second BEFORE UPDATE OF resupply_json ON liquidation_results
         WHEN OLD.liq_id = '43' BEGIN SELECT RAISE(ABORT, 'second update failed'); END;",
        )
        .unwrap();
    assert!(db.save_supply_operation(&operation).is_err());
    assert_eq!(realized_profit(&db, "42").await, "80000");
    assert!(db.queued_resupply().unwrap().is_empty());
    db.get_conn()
        .unwrap()
        .batch_execute("DROP TRIGGER fail_second")
        .unwrap();
    complete(&db);
    assert_eq!(realized_profit(&db, "42").await, "66667");
    assert_eq!(realized_profit(&db, "43").await, "73333");
    assert!(db.queued_resupply().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_history_does_not_hold_other_refills_open() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let proceeds = ready(&db, 100_000).await;
    db.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    enqueue_more(&db, 43, proceeds.clone()).await;
    enqueue_more(&db, 44, proceeds).await;
    db.get_conn().unwrap().batch_execute(
        r#"UPDATE liquidation_results SET resupply_json = '{"remaining": "invalid"}' WHERE liq_id = '42';
           UPDATE liquidation_results SET meta_json = '{"profit_snapshot":{"realized_profit_raw":"80000"},"receipt":false}'
           WHERE liq_id = '43';"#
    ).unwrap();
    let batch = db.queued_resupply().unwrap().pop().unwrap();
    assert_eq!(batch.proceeds.received, 200_000u64);
    db.start_resupply(candidate(&db, batch, 200_000, 200_000).await)
        .unwrap();
    complete(&db);
    assert!(db.queued_resupply().unwrap().is_empty());
    assert_eq!(realized_profit(&db, "44").await, "70000");
    let row = db.get_result("43").await.unwrap().unwrap();
    let meta: serde_json::Value = serde_json::from_str(&row.meta_json).unwrap();
    assert_eq!(meta["profit_snapshot"]["realized_profit_raw"], "70000");
    assert_eq!(meta["receipt"], false);
}

#[tokio::test]
async fn separate_positions_cannot_both_claim_the_same_spendable_balance() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let proceeds = ready(&db, 100_000).await;
    db.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let other = Principal::self_authenticating(b"other");
    enqueue_more(
        &db,
        43,
        DebtProceeds {
            pool: other,
            ..proceeds.clone()
        },
    )
    .await;
    enqueue_more(
        &db,
        44,
        DebtProceeds {
            profile: other,
            ..proceeds.clone()
        },
    )
    .await;
    enqueue_more(
        &db,
        45,
        DebtProceeds {
            owner: other,
            ..proceeds.clone()
        },
    )
    .await;
    let batches = db.queued_resupply().unwrap();
    assert_eq!(batches.len(), 4);
    let batch = |id| {
        batches
            .iter()
            .find(|batch| batch.parts[0].liquidation_id == id)
            .unwrap()
            .clone()
    };
    let first = candidate(&db, batch("42"), 100_000, 199_999).await;
    let second = candidate(&db, batch("43"), 100_000, 199_999).await;
    db.start_resupply(first).unwrap();
    let error = db.start_resupply(second).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<WalletHold>(),
        Some(WalletHold::Insufficient { .. })
    ));
    assert_eq!(db.active_supply_operations().unwrap().len(), 1);
}

#[tokio::test]
async fn a_pending_refill_claims_only_its_own_wallet_even_after_restart() {
    let file = NamedTempFile::new().unwrap();
    let original = store(&file);
    let (proceeds, operation, _) = prepared_resupply(&original).await;
    let stale = operation.wallet_funds.as_ref().unwrap();
    drop(original);
    let db = store(&file);
    let ledger = ledger_of(&proceeds.token).unwrap();
    assert_ne!(operation.owner, proceeds.owner);
    let funds = refill_funds(&db, &proceeds, 199_999).await;
    assert_eq!(funds.available(), 99_999u64);
    let main = WalletFunds::preview(&db, operation.owner, ledger, 100_000u64.into()).unwrap();
    assert_eq!(main.available(), 100_000u64);
    let current = db.obligations(Wallet::Resupply(proceeds.owner), ledger).unwrap();
    let wallet = Wallet::Resupply(proceeds.owner);
    assert!(main.check(wallet, ledger, &current, &1u8.into()).is_err());
    assert!(stale.check(wallet, ledger, &current, &100_000u64.into()).is_err());
    stale.check(wallet, ledger, &current, &99_999u64.into()).unwrap();
    let mut transfer = withdrawal("main", operation.owner, ledger);
    transfer.prepared = Some(send(ledger, 99_999));
    db.prepare_main_withdrawal(&transfer, &main).unwrap();
    assert_eq!(refill_funds(&db, &proceeds, 199_999).await.available(), 99_999u64);
}

#[tokio::test]
async fn a_deposit_and_wallet_repayment_with_the_same_id_and_amount_have_distinct_claims() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyRequest, SupplyWallet};
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let paid = receipt(91);
    let ledger = ledger_of(&paid.request.debt_asset).unwrap();
    let agent = ic_agent::Agent::builder()
        .with_url("http://127.0.0.1:4943")
        .build()
        .unwrap();
    let signed = agent
        .update(&Principal::from_slice(&[42]), "liquidate_with_slippage")
        .sign()
        .unwrap();
    let owner = signed.sender;
    let funds = |raw: u64| WalletFunds::preview(&db, owner, ledger, raw.into()).unwrap();
    db.admit_wallet("same", &paid.request, &signed, &10_000u64.into(), &funds(500_000))
        .unwrap();
    let request = SupplyRequest {
        id: "same".into(),
        pool: Principal::from_slice(&[11]),
        amount: "all".into(),
        action: SupplyAction::Deposit {
            source: SupplyWallet::Main,
        },
    };
    let mut op = db
        .insert_supply_operation(request, owner, Principal::anonymous(), "test".into())
        .unwrap();
    op.token = Some(paid.request.debt_asset.clone());
    op.phase = SupplyPhase::Funding {
        prepared: send(ledger, 109_999),
        profile: owner,
        source_account: owner.into(),
    };
    op.wallet_funds = Some(funds(390_000));
    db.save_supply_operation(&op).unwrap();
    assert_eq!(funds(390_000).available(), 170_000u64);
    op.phase = SupplyPhase::Crediting {
        profile: owner,
        transfer: "501".into(),
        subaccount: vec![0; 32],
    };
    db.save_supply_operation(&op).unwrap();
    db.mark_accepted("same", "91", &paid).await.unwrap();
    assert_eq!(funds(380_000).available(), 380_000u64);
}

#[tokio::test]
async fn a_broken_collateral_receipt_cannot_roll_back_a_confirmed_wallet_repayment() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let paid = receipt(91);
    db.create_submitting("wallet", &paid.request).await.unwrap();
    db.create_submitting("42", &{
        let mut other = paid.request.clone();
        other.liquidation.borrower = Principal::self_authenticating(b"other");
        other
    })
    .await
    .unwrap();
    db.mark_accepted("42", "42", &receipt(42)).await.unwrap();
    db.get_conn()
        .unwrap()
        .batch_execute("UPDATE liquidation_intents SET receipt_json = 'broken' WHERE intent_id = '42'")
        .unwrap();
    db.mark_accepted("wallet", "91", &paid).await.unwrap();
    assert!(db.get_result("91").await.unwrap().is_some());
    assert!(db.pending_debts().unwrap().is_empty());
}

#[tokio::test]
async fn a_shared_sweep_queues_a_refill_for_each_member() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let proceeds = ready(&db, 100_000).await;
    let ledger = ledger_of(&proceeds.token).unwrap();
    let mut row = db.get_result("42").await.unwrap().unwrap();
    let mut meta: LiqMetaWrapper = serde_json::from_str(&row.meta_json).unwrap();
    let mut holding = crate::persistance::ShareHolding::new(proceeds.profile, proceeds.pool, 100_000u64.into(), 0);
    holding.arrived = 100_000u64.into();
    holding.withdrawn = holding.seized.clone();
    holding.released_at = Some(1);
    meta.share_holding = Some(holding);
    db.get_conn()
        .unwrap()
        .batch_execute(&format!(
            "INSERT INTO payout_members(network, ledger, block, pool, outflow, input, owner_id, net)
         VALUES ('test', '{ledger}', '500', '{pool}', 'a', '401', '42', '100000'),
                ('test', '{ledger}', '500', '{pool}', 'b', '402', '43', '100000')",
            pool = proceeds.pool
        ))
        .unwrap();
    for (id, queued) in [(42u128, 1), (43, 2)] {
        row.id = id.to_string();
        meta.receipt.liquidation_result.as_mut().unwrap().id = id;
        row.meta_json = serde_json::to_string(&meta).unwrap();
        db.upsert_result(row.clone()).await.unwrap();
        db.finish_with_resupply(&row.id, proceeds.clone()).await.unwrap();
        let batches = db.queued_resupply().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].parts.len(), queued);
    }
}

#[tokio::test]
async fn a_funding_receipt_restarts_the_credit_window_after_a_long_wait() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let (_, mut operation, _) = prepared_resupply(&db).await;
    operation.created_at = 0;
    let mut sender = MockOutboundSender::new();
    sender
        .expect_submit()
        .once()
        .returning(|_| SendOutcome::Landed { receipt: "401".into() });
    send_deposit_funding(&db, &mut operation, &sender, vec![3; 32])
        .await
        .unwrap();
    db.save_supply_operation(&operation).unwrap();
    let saved = db.supply_operation(&operation.request.id).unwrap().unwrap();
    assert_eq!(saved.created_at, 0);
    assert!(matches!(saved.phase, SupplyPhase::Crediting { .. }));
    assert!(
        serde_json::to_value(saved).unwrap()["review_started_at"]
            .as_i64()
            .unwrap()
            > 0
    );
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
    assert!(reopened.queued_resupply().unwrap().is_empty());
    assert_eq!(refill_funds(&reopened, &proceeds, 100_000).await.available(), 0u8);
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
    assert_eq!(store.queued_resupply().unwrap()[0].proceeds.received, 100_000u64);
    assert_eq!(refill_funds(&store, &proceeds, 100_000).await.available(), 100_000u64);
}

#[tokio::test]
async fn preserves_one_refill_and_applies_its_fees_once_after_credit() {
    let file = NamedTempFile::new().unwrap();
    let first = store(&file);
    let proceeds = ready(&first, 100_000).await;
    first.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let next = store(&file);
    next.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    let wallet = receipt(77).request;
    next.create_submitting("independent", &wallet).await.unwrap();
    let deposit = next.queued_resupply().unwrap().pop().unwrap();
    let prepared = candidate(&next, deposit, 100_000, 100_000).await;
    next.start_resupply(prepared.clone()).unwrap();
    next.start_resupply(prepared).unwrap();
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
    let saved = next.get_result("42").await.unwrap().unwrap();
    let meta: LiqMetaWrapper = serde_json::from_str(&saved.meta_json).unwrap();
    assert_eq!(
        meta.profit_snapshot.unwrap().realized_profit_raw.as_deref(),
        Some("60000")
    );

    let rows = fee_rows(&file);
    assert_eq!(rows.len(), 2);
    assert_eq!(&rows[1][0], "ResupplyFee");
    assert_eq!(&rows[1][3], "-20000");
    assert_eq!(&rows[1][4], format!("resupply:42:{}", operation.request.id));
    assert_eq!(&rows[1][10], "ICP");
}

#[tokio::test]
async fn keeps_proceeds_too_small_to_pay_both_fees_in_the_wallet() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 20_000).await;
    store.finish_with_resupply("42", proceeds.clone()).await.unwrap();
    assert_eq!(store.queued_resupply().unwrap()[0].proceeds.received, 20_000u64);
    assert!(store.active_supply_operations().unwrap().is_empty());
    assert_eq!(refill_funds(&store, &proceeds, 20_000).await.available(), 20_000u64);
    assert!(confirmed_debt_proceeds(&receipt(42), &FinalizerResult::finished_without_swap(None, None)).is_none());
}

#[tokio::test]
async fn withdrawal_admission_persists_the_exact_send_independently_of_refills() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 100_000).await;
    let ledger = ledger_of(&proceeds.token).unwrap();
    let mut withdrawal = MainWithdrawal {
        id: "withdrawal".into(),
        owner: Principal::anonymous(),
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
    let funds = crate::liquidation::funding_policy::WalletFunds::preview(
        &store,
        withdrawal.owner,
        withdrawal.ledger,
        50_000u32.into(),
    )
    .unwrap();
    withdrawal.prepared = Some(send(ledger, 50_000));
    let error = store.prepare_main_withdrawal(&withdrawal, &funds).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<WalletHold>(),
        Some(WalletHold::Insufficient { .. })
    ));
    assert!(store.pending_main_withdrawals().unwrap().is_empty());
    withdrawal.prepared = Some(send(ledger, 49_999));
    store.prepare_main_withdrawal(&withdrawal, &funds).unwrap();

    let reopened = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let queued = reopened.queued_resupply().unwrap().pop().unwrap();
    reopened
        .start_resupply(candidate(&reopened, queued, 100_000, 100_000).await)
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
        error.downcast_ref::<WalletHold>(),
        Some(WalletHold::Withdrawal(_))
    ));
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
    let funds = crate::liquidation::funding_policy::WalletFunds::preview(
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
async fn a_refill_invalidates_only_the_resupply_balance_read_started_before_its_debit() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let (proceeds, mut operation, _) = prepared_resupply(&store).await;
    let ledger = ledger_of(&proceeds.token).unwrap();
    let before = WalletFunds::preview(&store, operation.owner, ledger, 200_000u32.into()).unwrap();
    let refill = refill_funds(&store, &proceeds, 200_000).await;
    operation.phase = SupplyPhase::Crediting {
        profile: proceeds.profile,
        transfer: "42".into(),
        subaccount: vec![0; 32],
    };
    store.save_supply_operation(&operation).unwrap();
    let after = store.main_obligations(operation.owner, ledger).unwrap();
    before
        .check(Wallet::Main(operation.owner), ledger, &after, &200_000u32.into())
        .unwrap();
    let wallet = Wallet::Resupply(proceeds.owner);
    let current = store.obligations(wallet, ledger).unwrap();
    assert!(refill.check(wallet, ledger, &current, &1u8.into()).is_err());
    assert_eq!(refill_funds(&store, &proceeds, 100_000).await.available(), 100_000u64);
}
