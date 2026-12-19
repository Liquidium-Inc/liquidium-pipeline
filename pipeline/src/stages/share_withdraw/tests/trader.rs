//! Exercises Trader reservations through the SQLite journal.
use super::*;
use crate::accounting::trader::{TraderJournal, funds};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;

use crate::{
    finalizers::{
        finalizer::{Finalizer, FinalizerError, FinalizerResult},
        profit_calculator::SimpleProfitCalculator,
    },
    stage::PipelineStage,
    stages::finalize::FinalizeStage,
};

fn queued(id: &str, budget: u64) -> LiqResultRecord {
    let mut row = held_record(id, budget, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.receipt.request.liquidation.collateral_share_receiver = Some(liquidator());
    encode_meta(&mut row, &meta).unwrap();
    row.status = ResultStatus::Enqueued;
    row
}

fn balance(value: u64) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Nat>()
        .once()
        .return_once(move |_, method, args| {
            assert_eq!(method, "icrc1_balance_of");
            let account: icrc_ledger_types::icrc1::account::Account = candid::decode_one(&args).unwrap();
            assert_eq!(account, trader().into());
            Ok(value.into())
        });
    agent
}

struct SwapLog(Mutex<Vec<u128>>);

#[async_trait::async_trait]
impl Finalizer for SwapLog {
    async fn finalize(&self, _: &dyn WalStore, receipt: ExecutionReceipt) -> Result<FinalizerResult, FinalizerError> {
        self.0.lock().unwrap().push(receipt.liquidation_result.unwrap().id);
        Ok(FinalizerResult::finished_without_swap(None, None))
    }
}

fn stage(
    fixture: &Fixture,
    balances: Vec<u64>,
) -> FinalizeStage<SwapLog, SqliteWalStore, SimpleProfitCalculator, MockPipelineAgent> {
    let mut agent = MockPipelineAgent::new();
    for available in balances {
        agent
            .expect_call_update::<Nat>()
            .once()
            .return_once(move |_, method, _| {
                assert_eq!(method, "icrc1_balance_of");
                Ok(available.into())
            });
    }
    FinalizeStage::new(
        fixture.wal.clone(),
        Arc::new(SwapLog(Mutex::new(Vec::new()))),
        Arc::new(SimpleProfitCalculator),
        Arc::new(agent),
        pool(),
        0,
        0,
    )
    .with_trader(trader())
}

#[derive(Default)]
struct ShortfallAlerts(Mutex<Vec<String>>);

#[async_trait::async_trait]
impl Watchdog for ShortfallAlerts {
    async fn notify(&self, ev: WatchdogEvent<'_>) {
        if let WatchdogEvent::OperatorRequired { details, .. } = ev {
            self.0.lock().unwrap().push(details);
        }
    }
}

#[tokio::test]
async fn competing_swaps_recheck_the_claim_even_after_restart_and_settlement() {
    let first = queued("7", 20);
    let next = queued("8", 10);
    let fixture = Fixture::with_rows(vec![first.clone(), next.clone()]).await;
    let wal = fixture.wal.as_ref();
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let before = funds(wal, &balance(20), trader(), ledger).await.unwrap();
    assert_eq!(before.available(), 20u8);
    wal.start_swap(&first, trader(), ledger, &20u8.into(), &before).unwrap();
    let restarted = SqliteWalStore::new(fixture._file.path().to_str().unwrap()).unwrap();
    let available = funds(&restarted, &balance(20), trader(), ledger).await.unwrap();
    assert_eq!(available.available(), 0u8);
    assert!(
        restarted
            .start_swap(&next, trader(), ledger, &10u8.into(), &before)
            .is_err()
    );
    let top_up = funds(&restarted, &balance(30), trader(), ledger).await.unwrap();
    assert_eq!(top_up.available(), 10u8);
    wal.update_status("7", ResultStatus::Succeeded, true).await.unwrap();
    assert!(wal.start_swap(&next, trader(), ledger, &10u8.into(), &before).is_err());
    let fresh = funds(&restarted, &balance(10), trader(), ledger).await.unwrap();
    restarted
        .start_swap(&next, trader(), ledger, &10u8.into(), &fresh)
        .unwrap();
}

#[tokio::test]
async fn admission_checks_the_exact_budget_ledger_and_saved_receipt() {
    let row = queued("7", 20);
    let fixture = Fixture::with_rows(vec![row.clone()]).await;
    let wal = fixture.wal.as_ref();
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let before = funds(wal, &balance(50), trader(), ledger).await.unwrap();
    assert!(wal.start_swap(&row, trader(), ledger, &10u8.into(), &before).is_err());
    let other = funds(wal, &balance(50), trader(), pool()).await.unwrap();
    assert!(wal.start_swap(&row, trader(), pool(), &20u8.into(), &other).is_err());
    let mut mismatched = queued("8", 20);
    mismatched.id = "7".into();
    wal.upsert_result(mismatched.clone()).await.unwrap();
    assert!(
        wal.start_swap(&mismatched, trader(), ledger, &20u8.into(), &before)
            .is_err()
    );
    wal.upsert_result(queued("7", 30)).await.unwrap();
    assert!(wal.start_swap(&row, trader(), ledger, &20u8.into(), &before).is_err());
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn largest_fitting_swap_wins_with_oldest_first_on_ties() {
    let mut recent = queued("3", 20);
    recent.created_at = 9;
    let fixture = Fixture::with_rows(vec![queued("1", 30), queued("2", 10), recent, queued("4", 20)]).await;
    let stage = stage(&fixture, vec![20, 20, 0]);
    stage.process(&()).await.unwrap();
    assert_eq!(*stage.finalizer.0.lock().unwrap(), vec![4]);
    assert_eq!(fixture.row("1").await.0.status, ResultStatus::Enqueued);
    assert_eq!(fixture.row("2").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn rotating_pages_find_a_funded_swap_behind_a_large_backlog() {
    let mut rows: Vec<_> = (1000..1200).map(|id| queued(&id.to_string(), 30)).collect();
    let mut small = queued("1200", 10);
    small.updated_at = 999;
    rows.push(small);
    let fixture = Fixture::with_rows(rows).await;
    let stage = stage(&fixture, vec![10, 10, 10, 10]);
    for _ in 0..3 {
        stage.process(&()).await.unwrap();
    }
    assert_eq!(*stage.finalizer.0.lock().unwrap(), vec![1200]);
}

#[tokio::test]
async fn a_direct_payment_is_reserved_before_the_settlement_worker_observes_it() {
    let mut row = queued("7", 20);
    row.status = ResultStatus::WaitingCollateral;
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.share_holding = None;
    meta.receipt.request.liquidation.collateral_share_receiver = None;
    let result = meta.receipt.liquidation_result.as_mut().unwrap();
    result.collateral_share_receiver = None;
    result.collateral_tx.status = TransferStatus::Pending;
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row, queued("8", 10)]).await;
    let stage = stage(&fixture, vec![20, 30]);
    stage.process(&()).await.unwrap();
    assert!(stage.finalizer.0.lock().unwrap().is_empty());
    stage.process(&()).await.unwrap();
    assert_eq!(*stage.finalizer.0.lock().unwrap(), vec![8]);
}

#[tokio::test]
async fn a_shortfall_survives_restart_and_parks_only_the_unfunded_swap() {
    let mut held = queued("7", SEIZED);
    held.status = ResultStatus::HeldAsShares;
    let fixture = Fixture::with_rows(vec![held]).await;
    let mut positions = liquid_pool(SEIZED, SEIZED);
    accept(&mut positions, SEIZED, SEIZED, "outflow-7");
    fixture.tick(positions).await;
    stage(&fixture, vec![0]).process(&()).await.unwrap();
    let (mut row, mut meta) = fixture.row("7").await;
    let holding = meta.share_holding.as_mut().unwrap();
    assert!(holding.shortfall_since.is_some());
    holding.shortfall_since = Some(now_ts() - 1801);
    encode_meta(&mut row, &meta).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();
    fixture.wal.upsert_result(queued("8", 10)).await.unwrap();
    let alerts = Arc::new(ShortfallAlerts::default());
    let worker = stage(&fixture, vec![10, 10]).with_watchdog(alerts.clone());
    worker.process(&()).await.unwrap();
    worker.process(&()).await.unwrap();
    let (parked, meta) = fixture.row("7").await;
    assert_eq!(parked.status, ResultStatus::OperatorRequired);
    assert_eq!(meta.share_holding.unwrap().withdrawn, SEIZED);
    assert_eq!(*worker.finalizer.0.lock().unwrap(), vec![8]);
    let messages = alerts.0.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains("outflow-7") && messages[0].contains("ckBTC"));
    assert_eq!(parked.last_error.as_ref(), messages.first());
}

#[tokio::test]
async fn an_expired_swap_rechecks_a_cached_shortfall_before_parking() {
    let mut small = queued("8", 10);
    let mut meta = decode_receipt_wrapper(&small).unwrap().unwrap();
    meta.share_holding.as_mut().unwrap().shortfall_since = Some(now_ts() - 1801);
    encode_meta(&mut small, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![queued("7", 20), small]).await;
    let worker = stage(&fixture, vec![0, 10]);
    worker.process(&()).await.unwrap();
    assert_eq!(*worker.finalizer.0.lock().unwrap(), vec![8]);
    assert_eq!(fixture.row("7").await.0.updated_at, 1);
    assert_eq!(fixture.holding("8").await.shortfall_since, None);
}
