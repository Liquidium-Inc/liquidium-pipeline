//! Exercises Trader reservations through the SQLite journal.
use super::*;
use crate::accounting::trader::{TraderJournal, funds};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;

fn queued(id: &str, budget: u64) -> LiqResultRecord {
    let mut row = held_record(id, budget, 1, true);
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
