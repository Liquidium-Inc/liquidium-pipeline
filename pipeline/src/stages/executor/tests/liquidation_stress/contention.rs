//! Checks overlapping claims, interruption and progress in other pools.
use super::*;

#[tokio::test]
async fn one_hundred_equal_offers_cannot_overdraw_either_source() {
    let fixture = Fixture::new();
    fixture.chain.set(pool(0), 25_000);
    fixture.chain.set(ledger(0), 25 * (1_000 + FEE));
    let requests = (0..100)
        .map(|id| request(id, Mode::ALL[id as usize % 4], 0, 1, 1_000))
        .collect();
    fixture.accepted(requests, 50).await;
    assert_eq!(fixture.main(0).available(), 0u8);
    assert_eq!(fixture.supply(0), 0);
    assert_eq!(fixture.supply(1), START);
    assert!(fixture.wal.pending_debts().unwrap().is_empty());
}

#[tokio::test]
async fn duplicate_borrowers_are_excluded_across_funding_modes_while_other_debts_progress() {
    let fixture = Fixture::new();
    let mut requests = Vec::new();
    let mut modes = Mode::ALL;
    for borrower in 0..10 {
        for debt in [0, 1] {
            for mode in modes {
                requests.push(request(borrower, mode, debt, 2, 1_000));
            }
            modes.rotate_left(1);
        }
    }
    let receipts = fixture
        .batch(&requests, |calls| {
            for mode in Mode::ALL {
                assert_eq!(calls.iter().filter(|call| call.mode == mode).count(), 5, "{mode:?}");
            }
            for call in calls.into_iter().rev() {
                fixture.chain.complete(call, Outcome::Paid);
            }
        })
        .await;
    assert_eq!(
        receipts
            .iter()
            .filter(|r| matches!(r.status, ExecutionStatus::Success))
            .count(),
        20
    );
    assert_eq!(fixture.chain.payments(), 20);
}

#[tokio::test]
async fn circular_and_same_pool_share_credits_never_become_free_supply() {
    let fixture = Fixture::new();
    for (id, (from, to)) in [(0, 1), (1, 2), (2, 0), (3, 3)].into_iter().enumerate() {
        fixture
            .accepted(vec![request(id as u64, Mode::SupplyShares, from, to, 500)], 1)
            .await;
    }
    for i in 0..4 {
        assert_eq!(fixture.chain.balance(pool(i)), START + CREDIT - 500);
        assert_eq!(fixture.supply(i), START - 500);
    }
    let requests = (0..4)
        .map(|i| request(50 + i as u64, Mode::SupplyTokens, i, 5, START - 500))
        .collect();
    fixture.accepted(requests, 4).await;
    for i in 0..4 {
        assert_eq!(fixture.supply(i), 0);
        assert_eq!(fixture.chain.balance(pool(i)), CREDIT);
    }
}

#[tokio::test]
async fn cancellation_after_payment_recovers_every_signed_reply_once() {
    let mut fixture = Fixture::new();
    let requests: Vec<_> = (0..40)
        .map(|id| request(id, Mode::ALL[id as usize % 4], 0, 1, 500))
        .collect();
    {
        let executor = fixture.executor();
        let future = executor.process(&requests);
        tokio::pin!(future);
        assert!(futures::poll!(&mut future).is_pending());
        let calls = fixture.chain.take_calls();
        assert_eq!(calls.len(), requests.len());
        for call in calls {
            fixture.chain.complete(call, Outcome::Paid);
        }
        // Drops the batch after Lending ran but before the executor could persist the replies.
    }
    tokio::task::yield_now().await;
    assert_eq!(fixture.wal.list_ambiguous().await.unwrap().len(), requests.len());
    fixture.reopen();
    assert_eq!(fixture.wal.pending_debts().unwrap().len(), requests.len());
    fixture
        .accepted(vec![request(100, Mode::SupplyTokens, 2, 3, 200)], 1)
        .await;
    assert_eq!(fixture.recover().await, requests.len());
    assert_eq!(fixture.recover().await, 0);
    assert_eq!(fixture.chain.payments(), requests.len() + 1);
    assert_eq!(fixture.supply(1), START);
    assert!(fixture.wal.pending_debts().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_stalled_position_read_allows_an_unrelated_payment_before_the_batch_timeout() {
    let fixture = Fixture::new();
    fixture.chain.stall(pool(0));
    let requests = vec![
        request(1, Mode::SupplyTokens, 0, 1, 500),
        request(2, Mode::SupplyTokens, 2, 3, 500),
    ];
    let executor = fixture.executor();
    let batch = executor.process(&requests);
    tokio::pin!(batch);
    assert!(futures::poll!(&mut batch).is_pending());
    let mut calls = fixture.chain.take_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].request.debt_pool_id, pool(2));
    fixture.chain.complete(calls.pop().unwrap(), Outcome::Paid);
    assert!(futures::poll!(&mut batch).is_pending());
    assert!(fixture.wal.get_result("1").await.unwrap().is_some());
    let receipts = tokio::time::timeout(Duration::from_secs(11), batch)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
    assert!(matches!(receipts[1].status, ExecutionStatus::Success));
    fixture
        .accepted(vec![request(3, Mode::WalletTokens, 0, 1, 500)], 1)
        .await;
}

#[tokio::test]
async fn external_changes_during_an_unanswered_debit_preserve_only_the_claim() {
    let fixture = Fixture::new();
    fixture.chain.set(pool(0), 100_000);
    let requests = vec![request(0, Mode::SupplyTokens, 0, 1, 40_000)];
    fixture
        .batch(&requests, |mut calls| {
            assert_eq!(fixture.supply(0), 60_000);
            fixture.chain.set(pool(0), 100_001);
            assert_eq!(fixture.supply(0), 60_001);
            fixture.chain.set(pool(0), 60_000);
            assert_eq!(fixture.supply(0), 20_000);
            fixture.chain.complete(calls.pop().unwrap(), Outcome::LostReply);
        })
        .await;
    assert_eq!(fixture.supply(0), 0);
    fixture
        .accepted(vec![request(1, Mode::SupplyTokens, 1, 2, 5_000)], 1)
        .await;
    assert_eq!(fixture.recover().await, 1);
    assert_eq!(fixture.supply(0), 20_000);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_executors_can_spend_the_last_offer_only_once_per_source() {
    const TASKS: usize = 16;
    let fixture = Fixture::new();
    fixture.chain.set(pool(0), CREDIT);
    fixture.chain.set(ledger(0), CREDIT + FEE);
    let barrier = Arc::new(tokio::sync::Barrier::new(TASKS + 1));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..TASKS {
        let executor = fixture.executor();
        let barrier = barrier.clone();
        tasks.spawn(async move {
            let requests = vec![request(i as u64, Mode::ALL[i % 4], 0, 1, CREDIT)];
            let job = executor.process(&requests);
            tokio::pin!(job);
            barrier.wait().await;
            let first = futures::poll!(&mut job);
            barrier.wait().await;
            let result = match first {
                std::task::Poll::Ready(result) => result,
                std::task::Poll::Pending => job.await,
            };
            matches!(result.unwrap()[0].status, ExecutionStatus::Success)
        });
    }
    tokio::time::timeout(Duration::from_secs(30), async {
        barrier.wait().await;
        barrier.wait().await;
        let calls = fixture.chain.take_calls();
        assert_eq!(calls.len(), 2);
        assert_ne!(calls[0].mode.supply(), calls[1].mode.supply());
        assert_eq!(fixture.main(0).available(), 0u8);
        assert_eq!(fixture.supply(0), 0);
        for call in calls {
            fixture.chain.complete(call, Outcome::Paid);
        }
        let mut paid = 0;
        while let Some(task) = tasks.join_next().await {
            paid += usize::from(task.unwrap());
        }
        assert_eq!(paid, 2);
    })
    .await
    .expect("racing submissions stalled");
    assert_eq!(fixture.chain.balance(pool(0)), 0);
    assert_eq!(fixture.chain.balance(ledger(0)), 0);
    assert!(fixture.wal.pending_debts().unwrap().is_empty());
}

#[tokio::test]
async fn unresolved_debits_leave_the_rest_available_for_later_cycles() {
    let mut fixture = Fixture::new();
    let offer = CREDIT + FEE;
    fixture.chain.set(pool(0), 22 * CREDIT);
    fixture.chain.set(ledger(0), 22 * offer);
    let outstanding = vec![
        request(1, Mode::WalletTokens, 0, 1, CREDIT),
        request(2, Mode::SupplyTokens, 0, 1, CREDIT),
    ];
    fixture
        .batch(&outstanding, |calls| {
            assert_eq!(calls.len(), 2);
            for call in calls {
                fixture.chain.complete(call, Outcome::LostReply);
            }
        })
        .await;
    fixture.reopen();
    for cycle in 0..10 {
        let requests = Mode::ALL
            .into_iter()
            .enumerate()
            .map(|(i, mode)| request(10 + cycle * 4 + i as u64, mode, 0, 1, CREDIT))
            .collect();
        fixture.accepted(requests, 4).await;
        assert_eq!(fixture.wal.pending_debts().unwrap().len(), 2);
        assert_eq!(fixture.supply(0), (18 - cycle * 2) * CREDIT);
        assert_eq!(fixture.main(0).available(), (18 - cycle * 2) * offer);
        assert_eq!(fixture.supply(1), START);
    }
    let final_offers = vec![
        request(90, Mode::WalletTokens, 0, 1, CREDIT),
        request(91, Mode::SupplyTokens, 0, 1, CREDIT),
    ];
    fixture.accepted(final_offers.clone(), 0).await;
    assert_eq!(fixture.recover().await, 2);
    fixture.accepted(final_offers, 2).await;
    assert_eq!(fixture.chain.payments(), 44);
}

#[tokio::test(start_paused = true)]
async fn wallet_read_failures_defer_only_the_affected_opportunity() {
    for method in ["icrc1_fee", "icrc1_balance_of"] {
        for stall in [true, false] {
            let fixture = Fixture::new();
            fixture.chain.interrupt_read(ledger(0), method, stall);
            let requests = vec![
                request(1, Mode::WalletTokens, 0, 1, 500),
                request(2, Mode::WalletTokens, 2, 3, 500),
            ];
            let executor = fixture.executor();
            let batch = executor.process(&requests);
            tokio::pin!(batch);
            assert!(futures::poll!(&mut batch).is_pending());
            let mut calls = fixture.chain.take_calls();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].request.debt_pool_id, pool(2));
            fixture.chain.complete(calls.pop().unwrap(), Outcome::Paid);
            let receipts = tokio::time::timeout(Duration::from_secs(11), batch)
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
            assert!(matches!(receipts[1].status, ExecutionStatus::Success));
            assert!(fixture.wal.get_result("1").await.unwrap().is_some());
            assert!(fixture.wal.pending_debts().unwrap().is_empty());
        }
    }
}

#[tokio::test]
async fn a_broken_wallet_journal_still_fails_admission_before_sending() {
    use diesel::{Connection, SqliteConnection, connection::SimpleConnection};
    let fixture = Fixture::new();
    SqliteConnection::establish(fixture.file.path().to_str().unwrap())
        .unwrap()
        .batch_execute("ALTER TABLE supply_operations RENAME TO unavailable_operations")
        .unwrap();
    let requests = vec![request(1, Mode::WalletTokens, 0, 1, 500)];
    let executor = fixture.executor();
    assert!(executor.process(&requests).await.is_err());
    assert!(fixture.chain.take_calls().is_empty());
}
