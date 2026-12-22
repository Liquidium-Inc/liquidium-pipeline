use candid::{Nat, Principal};
use diesel::connection::SimpleConnection;
use liquidium_pipeline_core::outbound::{MockOutboundSender, PreparedSend, SendOutcome};
use tempfile::NamedTempFile;

use crate::{
    accounting::wallet::{Wallet, WalletFunds, WalletJournal},
    liquidation::{
        share_position_adapter::ledger_of,
        supply_service::{
            SupplyAction, SupplyError, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet, send_deposit_funding,
        },
    },
    persistance::{
        LiquidationIntentStore, WalStore,
        liquidation_intake::tests::receipt,
        main_transfers::{
            WalletHold, WalletWithdrawal, MainWithdrawalResolution,
            tests::{send, withdrawal},
        },
    },
    utils::now_ts,
};

use super::SqliteWalStore;

fn store(file: &NamedTempFile) -> SqliteWalStore {
    SqliteWalStore::new(file.path().to_str().unwrap()).unwrap()
}

#[derive(Clone)]
struct Destination {
    token: liquidium_pipeline_core::tokens::chain_token::ChainToken,
    owner: Principal,
    profile: Principal,
    pool: Principal,
}

fn destination() -> Destination {
    let request = receipt(42).request;
    Destination {
        pool: request.liquidation.debt_pool_id,
        token: request.debt_asset,
        owner: Principal::from_slice(&[21]),
        profile: Principal::self_authenticating(b"refill profile"),
    }
}

async fn refill_funds(store: &SqliteWalStore, proceeds: &Destination, balance: u64) -> WalletFunds {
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

async fn candidate(store: &SqliteWalStore, proceeds: &Destination, debit: u32, balance: u64) -> SupplyOperation {
    let mut operation = SupplyOperation::new(
        SupplyRequest {
            id: uuid::Uuid::new_v4().to_string(),
            pool: proceeds.pool,
            action: SupplyAction::Deposit {
                source: SupplyWallet::Resupply,
                asset: Some(proceeds.token.asset_id()),
            },
            amount: debit.to_string(),
        },
        Principal::anonymous(),
        Principal::management_canister(),
        "https://icp0.io".into(),
    );
    let mut prepared = send(ledger_of(&proceeds.token).unwrap(), debit - 1);
    let mut transfer = liquidium_pipeline_connectors::outbound::IcpSend::from_prepared(&prepared).unwrap();
    transfer.fee = Some(proceeds.token.fee());
    transfer.amount = Nat::from(debit) - proceeds.token.fee();
    prepared.payload = serde_json::to_string(&transfer).unwrap();
    operation.token = Some(proceeds.token.clone());
    operation.wallet_funds = Some(refill_funds(store, proceeds, balance).await);
    operation.phase = SupplyPhase::Funding {
        prepared,
        profile: proceeds.profile,
        source_account: proceeds.owner.into(),
    };
    operation
}

async fn prepared_resupply(store: &SqliteWalStore) -> (Destination, SupplyOperation, PreparedSend) {
    let proceeds = destination();
    let candidate = candidate(store, &proceeds, 100_000, 199_999).await;
    let funds = candidate.wallet_funds.clone();
    store.start_resupply(candidate).unwrap();
    let mut operation = store.active_supply_operations().unwrap().pop().unwrap();
    operation.wallet_funds = funds;
    let SupplyPhase::Funding { prepared, .. } = operation.phase.clone() else {
        panic!()
    };
    (proceeds, operation, prepared)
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
async fn refill_export_reloads_after_truncation_or_replacement() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    prepared_resupply(&db).await;
    complete(&db);
    let csv = NamedTempFile::new().unwrap();
    let exporter = crate::stages::export::ExportStage {
        path: csv.path().to_str().unwrap().into(),
    };
    exporter.export_refill_fees(&db).unwrap();
    let expected = std::fs::read_to_string(csv.path()).unwrap();
    assert_eq!(expected.lines().count(), 3);
    csv.as_file().set_len(0).unwrap();
    exporter.export_refill_fees(&db).unwrap();
    assert_eq!(std::fs::read_to_string(csv.path()).unwrap(), expected);

    let replacement = NamedTempFile::new().unwrap();
    let other = expected.replace("resupply:", "external:");
    std::fs::write(replacement.path(), &other).unwrap();
    replacement.persist(csv.path()).unwrap();
    exporter.export_refill_fees(&store(&file)).unwrap();
    exporter.export_refill_fees(&db).unwrap();
    let rows = std::fs::read_to_string(csv.path()).unwrap();
    assert!(rows.starts_with(&other));
    assert_eq!(rows.lines().count(), 5);
}

#[tokio::test]
async fn a_partial_refill_and_late_top_up_use_only_the_live_balance_after_restart() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let route = destination();
    let first = candidate(&db, &route, 40_000, 100_000).await;
    db.start_resupply(first.clone()).unwrap();
    db.start_resupply(first).unwrap();
    assert_eq!(db.active_supply_operations().unwrap().len(), 1);
    complete(&db);
    drop(db);

    let db = store(&file);
    let funds = refill_funds(&db, &route, 60_000 + 25_000).await;
    assert_eq!(funds.available(), 85_000u64);
    db.start_resupply(candidate(&db, &route, 85_000, 85_000).await).unwrap();
    complete(&db);
    let rows = fee_rows(&file);
    assert_eq!(rows.len(), 5);
    assert_eq!(
        rows[1..]
            .iter()
            .map(|row| &row[4])
            .collect::<std::collections::HashSet<_>>()
            .len(),
        4
    );
    for row in &rows[1..] {
        assert_eq!(&row[0], "ResupplyFee");
        assert_eq!(&row[3], "-10000");
        assert_eq!(&row[10], "ICP");
    }
}

#[tokio::test]
async fn a_refund_only_restores_funds_that_reached_resupply() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let (route, mut op, _) = prepared_resupply(&db).await;
    assert_eq!(fee_rows(&file).len(), 1);
    op.phase = SupplyPhase::Crediting {
        profile: route.profile,
        transfer: "42".into(),
        subaccount: vec![3; 32],
    };
    db.save_supply_operation(&op).unwrap();
    let folder = tempfile::tempdir().unwrap();
    let csv = folder.path().join("exports/executions.csv");
    let exporter = crate::stages::export::ExportStage {
        path: csv.to_str().unwrap().into(),
    };
    exporter.export_refill_fees(&db).unwrap();
    assert_eq!(csv::Reader::from_path(&csv).unwrap().records().count(), 1);
    assert_eq!(fee_rows(&file).len(), 2);
    op.phase = SupplyPhase::Refunded {
        receipt: "refund".into(),
    };
    db.save_supply_operation(&op).unwrap();
    exporter.export_refill_fees(&db).unwrap();
    exporter.export_refill_fees(&store(&file)).unwrap();
    assert_eq!(csv::Reader::from_path(&csv).unwrap().records().count(), 2);
    assert!(!db.supply_pool_busy(route.pool).unwrap());
    assert_eq!(refill_funds(&db, &route, 0).await.available(), 0u8);
    assert_eq!(refill_funds(&db, &route, 70_000).await.available(), 70_000u64);
    assert!(
        db.start_resupply(candidate(&db, &route, 100_000, 70_000).await)
            .is_err()
    );
    let rows = fee_rows(&file);
    assert_eq!(rows.len(), 3);
    assert!(rows[1][4].ends_with(":transfer"));
    assert!(rows[2][4].ends_with(":sweep"));
}

#[tokio::test]
async fn separate_positions_cannot_both_claim_the_same_spendable_balance() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let first = candidate(&db, &destination(), 100_000, 199_999).await;
    let other = Destination {
        pool: Principal::self_authenticating(b"other"),
        ..destination()
    };
    let second = candidate(&db, &other, 100_000, 199_999).await;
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
    db.prepare_wallet_withdrawal(&transfer, &main).unwrap();
    assert_eq!(refill_funds(&db, &proceeds, 199_999).await.available(), 99_999u64);
}

#[tokio::test]
async fn a_deposit_and_wallet_repayment_with_the_same_id_and_amount_have_distinct_claims() {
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
            asset: Some(paid.request.debt_asset.asset_id()),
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
async fn a_funding_receipt_restarts_the_credit_window_after_a_long_wait() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let (_, mut operation, _) = prepared_resupply(&db).await;
    let created_at = now_ts() - 3_500;
    operation.created_at = created_at;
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
    assert_eq!(saved.created_at, created_at);
    assert!(matches!(saved.phase, SupplyPhase::Crediting { .. }));
    assert!(
        serde_json::to_value(saved).unwrap()["review_started_at"]
            .as_i64()
            .unwrap()
            > created_at
    );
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
    assert_eq!(fee_rows(&file).len(), 1);
    assert_eq!(refill_funds(&store, &proceeds, 100_000).await.available(), 100_000u64);
}

#[tokio::test]
async fn withdrawal_admission_persists_the_exact_send_independently_of_refills() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = destination();
    let ledger = ledger_of(&proceeds.token).unwrap();
    let mut withdrawal = WalletWithdrawal {
        source: Default::default(),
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
    let funds = crate::liquidation::funding_policy::WalletFunds::preview(
        &store,
        withdrawal.owner,
        withdrawal.ledger,
        50_000u32.into(),
    )
    .unwrap();
    withdrawal.prepared = Some(send(ledger, 50_000));
    let error = store.prepare_wallet_withdrawal(&withdrawal, &funds).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<WalletHold>(),
        Some(WalletHold::Insufficient { .. })
    ));
    assert!(store.pending_wallet_withdrawals().unwrap().is_empty());
    withdrawal.prepared = Some(send(ledger, 49_999));
    store.prepare_wallet_withdrawal(&withdrawal, &funds).unwrap();

    let reopened = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    reopened
        .start_resupply(candidate(&reopened, &proceeds, 100_000, 100_000).await)
        .unwrap();
    assert_eq!(reopened.active_supply_operations().unwrap().len(), 1);
    assert_eq!(
        reopened.pending_wallet_withdrawals().unwrap().pop().unwrap().prepared,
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
    let mut withdrawal = WalletWithdrawal {
        source: Default::default(),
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
    store.prepare_wallet_withdrawal(&withdrawal, &funds).unwrap();
    store
        .resolve_wallet_withdrawal(&withdrawal.id, MainWithdrawalResolution::Landed { block: 6 })
        .unwrap();
    assert!(store.prepared_wallet_withdrawal("operator").unwrap().is_none());
    assert!(
        store
            .resolve_wallet_withdrawal(&withdrawal.id, MainWithdrawalResolution::Landed { block: 7 })
            .is_err()
    );
    assert!(store.pending_wallet_withdrawals().unwrap().is_empty());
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

#[tokio::test]
async fn manual_and_automatic_deposits_admit_one_winner_and_replay_its_id() {
    let file = NamedTempFile::new().unwrap();
    let db = store(&file);
    let route = destination();
    let refill = candidate(&db, &route, 40_000, 100_000).await;
    let manual = SupplyRequest {
        id: uuid::Uuid::new_v4().to_string(),
        action: SupplyAction::Deposit {
            source: SupplyWallet::Main,
            asset: Some(route.token.asset_id()),
        },
        ..refill.request.clone()
    };
    let submit =
        |request| db.insert_supply_operation(request, refill.owner, refill.lending_canister, refill.ic_url.clone());
    let barrier = std::sync::Barrier::new(2);
    let result = std::thread::scope(|scope| {
        let automatic = scope.spawn(|| {
            barrier.wait();
            db.start_resupply(refill.clone()).unwrap();
        });
        barrier.wait();
        let result = submit(manual.clone());
        automatic.join().unwrap();
        result
    });
    let saved = db.active_supply_operations().unwrap();
    assert_eq!(saved.len(), 1);
    match result {
        Ok(_) => {
            assert_eq!(saved[0].request, manual);
            assert_eq!(submit(manual.clone()).unwrap().request, manual);
        }
        Err(error) => {
            assert_eq!(saved[0].request, refill.request);
            assert!(matches!(error.downcast_ref::<SupplyError>(), Some(SupplyError::Busy)));
        }
    }
    let other = SupplyRequest {
        id: uuid::Uuid::new_v4().to_string(),
        ..manual
    };
    assert!(matches!(
        submit(other).unwrap_err().downcast_ref::<SupplyError>(),
        Some(SupplyError::Busy)
    ));
}
