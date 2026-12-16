use candid::{Nat, Principal};
use diesel::connection::SimpleConnection;
use tempfile::NamedTempFile;

use crate::{
    finalizers::finalizer::FinalizerResult,
    liquidation::{
        funding_policy::SelectedFunding, resupply_proceeds::confirmed_debt_proceeds, share_position_adapter::ledger_of,
        supply_service::SupplyPhase,
    },
    persistance::{
        LiqMetaWrapper, LiqResultRecord, LiquidationIntentStore, ResultStatus, WalProfitSnapshot, WalStore,
        liquidation_intake::tests::receipt,
    },
};

use super::super::{DebtProceeds, SqliteWalStore};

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

#[tokio::test]
async fn finalization_and_proceeds_commit_together() {
    let file = NamedTempFile::new().unwrap();
    let store = store(&file);
    let proceeds = ready(&store, 100_000).await;
    store.get_conn().unwrap().batch_execute(
        "CREATE TRIGGER refuse_refill BEFORE INSERT ON liquidation_resupply BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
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

    assert_eq!(reserved(&next), Nat::from(0u8));
    let saved = next.get_result("42").await.unwrap().unwrap();
    let meta: LiqMetaWrapper = serde_json::from_str(&saved.meta_json).unwrap();
    assert_eq!(
        meta.profit_snapshot.unwrap().realized_profit_raw.as_deref(),
        Some("60000")
    );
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
