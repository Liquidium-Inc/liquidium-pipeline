//! Flow tests of the withdraw step on a real SQLite store.
use super::*;

/// Stores row 7 with an accepted withdraw that started `age_secs` ago.
async fn with_accepted_withdraw(fixture: &Fixture, age_secs: i64) {
    let (mut row, mut wrapper) = fixture.row("7").await;
    let holding = wrapper.share_holding.as_mut().unwrap();
    holding.withdrawn = Nat::from(SEIZED);
    holding.open = Some(OpenWithdraw::Accepted {
        outflow_id: "withdraw_1".to_string(),
        amount: Nat::from(SEIZED),
        after_index: 500,
        at: now_ts() - age_secs,
    });
    encode_meta(&mut row, &wrapper).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();
}

fn failing_lookup() -> MockSharePositions {
    let mut positions = MockSharePositions::new();
    positions
        .expect_arrived()
        .returning(|_| Err("ledger index unreachable".to_string()));
    positions
}

/// Stores an unknown withdraw with its signed expiry and the original start time.
async fn with_submitting_withdraw(fixture: &Fixture, expiry_timestamp: Option<u64>, at: i64) {
    let (mut row, mut wrapper) = fixture.row("7").await;
    wrapper.share_holding.as_mut().unwrap().open = Some(OpenWithdraw::Submitting {
        amount: Nat::from(SEIZED),
        shares_before: Nat::from(SHARES),
        expiry_timestamp,
        after_index: 500,
        at,
    });
    encode_meta(&mut row, &wrapper).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();
}

#[tokio::test]
async fn a_held_row_is_enqueued_at_acceptance_without_claiming_delivery() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;

    // Leaves the surplus supplied even for the only held row.
    let mut positions = liquid_pool(1_000_000, SEIZED + 50);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    fixture.tick(positions).await;

    let (row, wrapper) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Enqueued);
    let liquidation = wrapper.receipt.liquidation_result.unwrap();
    assert_eq!(liquidation.amounts.collateral_received, Nat::from(SEIZED - 20));
    let holding = wrapper.share_holding.unwrap();
    assert_eq!(holding.seized, Nat::from(SEIZED));
    assert_eq!(holding.arrived, 0u8);
    assert_eq!(holding.net_withdrawals(), SEIZED - 20);
    assert_eq!(holding.interest(), Nat::from(0u8));
    assert!(holding.released_at.is_some());
    assert_eq!(holding.open, None);
}

#[tokio::test]
async fn a_paid_holding_is_released_while_another_debit_is_uncertain() {
    let fixture = Fixture::with_rows(vec![
        held_record("7", SEIZED, 100, true),
        held_record("8", SEIZED, 200, true),
    ])
    .await;
    with_submitting_withdraw(&fixture, None, now_ts()).await;
    let (mut parked, _) = fixture.row("7").await;
    parked.status = ResultStatus::OperatorRequired;
    fixture.wal.upsert_result(parked).await.unwrap();
    let (mut paid, mut wrapper) = fixture.row("8").await;
    let holding = wrapper.share_holding.as_mut().unwrap();
    holding.withdrawn = SEIZED.into();
    holding.arrived = (SEIZED - 20).into();
    encode_meta(&mut paid, &wrapper).unwrap();
    fixture.wal.upsert_result(paid).await.unwrap();

    fixture.tick(MockSharePositions::new()).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::OperatorRequired);
    assert_eq!(fixture.row("8").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn a_pool_without_liquidity_sends_no_withdraw() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let mut positions = MockSharePositions::new();
    positions.expect_available_liquidity().returning(|_| Ok(Nat::from(0u8)));
    positions
        .expect_confirmed_position()
        .returning(|_, _, _| Ok(position(SEIZED, SHARES)));
    positions.expect_withdraw().times(0);
    fixture.tick(positions).await;

    let holding = fixture.holding("7").await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
    assert_eq!(holding.open, None);
    assert!(holding.next_try_at > now_ts());
    assert_eq!(holding.last_note.as_deref(), Some("the pool has no free liquidity"));

    // The wait is not over. Thus the next tick does not read the pool.
    fixture.tick(MockSharePositions::new()).await;
}

/// The canister traps when the liquidity is gone between the read and the call.
#[tokio::test]
async fn a_rejected_withdraw_is_tried_again_later() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;

    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(|_, _, _, _, _| Err(WithdrawFailure::NotExecuted("canister trapped".to_string())));
    fixture.tick(positions).await;

    let holding = fixture.holding("7").await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
    assert_eq!(holding.open, None);
    assert_eq!(holding.withdrawn, Nat::from(0u8));
    assert!(holding.next_try_at > now_ts());

    fixture.make_due("7").await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_2");
    fixture.tick(positions).await;
    assert_eq!(fixture.holding("7").await.withdrawn, Nat::from(SEIZED));
}

#[tokio::test]
async fn a_refusal_that_can_pass_waits_and_another_one_goes_to_an_operator() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(|_, _, _, _, _| Err(WithdrawFailure::Refused(ProtocolError::PoolFrozen)));
    fixture.tick(positions).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
    assert_eq!(fixture.holding("7").await.open, None);

    fixture.make_due("7").await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(|_, _, _, _, _| Err(WithdrawFailure::Refused(ProtocolError::InvalidTargetPrincipal)));
    fixture.tick(positions).await;
    let (row, _) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::OperatorRequired);
    assert!(row.last_error.unwrap().contains("InvalidTargetPrincipal"));
}

#[tokio::test]
async fn liquidity_for_a_part_withdraws_the_part_and_the_rest_later() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;

    let mut positions = liquid_pool(40_000, SEIZED);
    accept(&mut positions, 40_000, 40_000, "withdraw_1");
    fixture.tick(positions).await;

    let holding = fixture.holding("7").await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
    assert_eq!(holding.remaining(), Nat::from(60_000u64));
    assert_eq!(holding.net_withdrawals(), Nat::from(39_980u64));

    // Withdraws only the recorded rest, leaving the surplus supplied.
    let mut positions = liquid_pool(1_000_000, 60_010);
    accept(&mut positions, 60_000, 60_000, "withdraw_2");
    fixture.tick(positions).await;

    let (row, wrapper) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Enqueued);
    assert_eq!(
        wrapper.receipt.liquidation_result.unwrap().amounts.collateral_received,
        Nat::from(99_960u64)
    );
    assert_eq!(wrapper.share_holding.unwrap().interest(), Nat::from(0u8));
}

#[tokio::test]
async fn an_empty_position_parks_the_row_and_a_written_off_rest_sends_it_to_the_swap() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;

    let mut positions = liquid_pool(40_000, SEIZED);
    accept(&mut positions, 40_000, 40_000, "withdraw_1");
    fixture.tick(positions).await;

    // The position is empty, but the row still expects 60,000.
    fixture.tick(liquid_pool(1_000_000, 0)).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::OperatorRequired);

    // The operator answer `--absent` writes the rest off and gives the row back to the withdraw step.
    let (mut row, mut wrapper) = fixture.row("7").await;
    let holding = wrapper.share_holding.as_mut().unwrap();
    holding.written_off = holding.remaining();
    row.status = ResultStatus::HeldAsShares;
    encode_meta(&mut row, &wrapper).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();
    fixture.tick(liquid_pool(1_000_000, 0)).await;

    let (row, wrapper) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Enqueued);
    assert_eq!(
        wrapper.receipt.liquidation_result.unwrap().amounts.collateral_received,
        Nat::from(39_980u64)
    );
}

#[tokio::test]
async fn an_expired_unknown_withdraw_is_parked_without_a_position_read_or_retry() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(|_, _, _, _, _| Err(WithdrawFailure::Ambiguous("timeout".to_string())));
    fixture.tick(positions).await;
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));

    let no_recovery_calls = || {
        let mut positions = MockSharePositions::new();
        positions.expect_confirmed_position().times(0);
        positions.expect_withdraw().times(0);
        positions
    };
    // Waits through the signed expiry and clock margin.
    fixture
        .age_open_withdraw("7", WITHDRAW_EXPIRY_SECS + CLOCK_MARGIN_SECS - 5)
        .await;
    fixture.tick(no_recovery_calls()).await;
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));

    fixture.age_open_withdraw("7", 10).await;
    fixture.tick(no_recovery_calls()).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::OperatorRequired);
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));
}

/// Sends the exact expiry already stored in the durable intent, even when the reply is lost.
#[tokio::test]
async fn the_signed_expiry_is_saved_before_the_withdraw_call() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let wal = fixture.wal.clone();
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(move |_, _, _, _, expiry| {
            let rows = wal.list_recent(10).unwrap();
            let wrapper = decode_receipt_wrapper(&rows[0]).unwrap().unwrap();
            let Some(OpenWithdraw::Submitting { expiry_timestamp, .. }) = wrapper.share_holding.unwrap().open else {
                panic!("the intent must be durable before submission");
            };
            assert_eq!(expiry_timestamp, Some(expiry));
            assert!(expiry > now_ts() as u64);
            Err(WithdrawFailure::Ambiguous("reply lost".to_string()))
        });

    fixture.tick(positions).await;

    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting {
            expiry_timestamp: Some(_),
            ..
        })
    ));
}

/// Keeps the row and its pool locked when the saved start is old but the signed request is still valid.
#[tokio::test]
async fn an_old_start_does_not_expire_a_newer_signed_request() {
    let fixture = Fixture::with_rows(vec![
        held_record("7", SEIZED, 100, true),
        held_record("8", SEIZED, 200, true),
    ])
    .await;
    with_submitting_withdraw(&fixture, Some((now_ts() + 30) as u64), now_ts() - 181).await;
    let mut positions = MockSharePositions::new();
    positions.expect_confirmed_position().times(0);
    positions.expect_withdraw().times(0);

    fixture.tick(positions).await;

    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));
    assert!(fixture.holding("8").await.open.is_none());
}

/// Parks a legacy intent without guessing its signed expiry, and keeps its open withdraw.
#[tokio::test]
async fn an_unknown_withdraw_without_a_saved_expiry_needs_an_operator() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    with_submitting_withdraw(&fixture, None, now_ts() - 8 * 86_400).await;
    let mut positions = MockSharePositions::new();
    positions.expect_confirmed_position().times(0);
    positions.expect_withdraw().times(0);

    fixture.tick(positions).await;

    assert_eq!(fixture.row("7").await.0.status, ResultStatus::OperatorRequired);
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));
}

#[tokio::test]
async fn a_parked_accepted_withdrawal_frees_its_pool() {
    let mut parked = held_record("7", SEIZED, 100, true);
    let mut wrapper = decode_receipt_wrapper(&parked).unwrap().unwrap();
    let holding = wrapper.share_holding.as_mut().unwrap();
    holding.withdrawn = Nat::from(SEIZED);
    holding.open = Some(OpenWithdraw::Accepted {
        outflow_id: "withdraw_1".to_string(),
        amount: Nat::from(SEIZED),
        after_index: 500,
        at: 1,
    });
    encode_meta(&mut parked, &wrapper).unwrap();
    parked.status = ResultStatus::OperatorRequired;
    let fixture = Fixture::with_rows(vec![parked, held_record("8", 30_000, 200, true)]).await;

    let mut positions = liquid_pool(1_000_000, 30_000);
    accept(&mut positions, 30_000, 30_000, "withdraw_2");
    fixture.tick(positions).await;
    assert_eq!(fixture.row("8").await.0.status, ResultStatus::Enqueued);
}

/// A parked row without an open withdraw still owns its shares.
/// Thus the last held row of the pool withdraws its own amount, and not the whole position as interest.
#[tokio::test]
async fn a_parked_row_with_shares_left_keeps_them_out_of_the_last_row_withdraw() {
    let parked_shares = SEIZED * 3 / 100;
    let mut parked = held_record("7", parked_shares, 100, true);
    parked.status = ResultStatus::OperatorRequired;
    let fixture = Fixture::with_rows(vec![parked, held_record("8", SEIZED, 200, true)]).await;

    // The position is 3% above the held row, which is inside the interest limit of a last row.
    let mut positions = liquid_pool(1_000_000, SEIZED + parked_shares);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    fixture.tick(positions).await;

    assert_eq!(fixture.holding("8").await.withdrawn, Nat::from(SEIZED));
    assert_eq!(fixture.holding("7").await.withdrawn, Nat::from(0u8));
}

#[tokio::test]
async fn two_rows_of_one_pool_withdraw_one_after_the_other() {
    let fixture = Fixture::with_rows(vec![
        held_record("7", SEIZED, 100, true),
        held_record("8", 30_000, 200, true),
    ])
    .await;

    let mut positions = liquid_pool(1_000_000, SEIZED + 30_000);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    accept(&mut positions, 30_000, 30_000, "withdraw_2");
    fixture.tick(positions).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);
    assert_eq!(fixture.row("8").await.0.status, ResultStatus::Enqueued);
}

/// A parked row of the same pool keeps its shares. Thus the last held row must not take the whole position.
#[tokio::test]
async fn a_position_far_above_the_row_amount_is_not_withdrawn_as_a_whole() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let mut positions = liquid_pool(1_000_000, SEIZED * 2);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    fixture.tick(positions).await;
    assert_eq!(fixture.holding("7").await.withdrawn, Nat::from(SEIZED));
}

#[tokio::test]
async fn same_asset_supply_keeps_verified_shares_and_frees_the_earmark_without_a_withdrawal() {
    use crate::liquidation::{funding_policy::SelectedFunding, supply_reservations::SupplyPositionKey};
    let mut row = held_record("7", SEIZED, 100, false);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    let key = SupplyPositionKey {
        profile: liquidator(),
        pool: pool(),
    };
    meta.receipt.request.funding = SelectedFunding::Supply { profile: key.profile };
    meta.receipt.request.liquidation.collateral_share_receiver = Some(key.profile);
    meta.receipt.request.debt_asset = meta.receipt.request.collateral_asset.clone();
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row]).await;
    fixture.tick(MockSharePositions::new()).await;
    let (mut row, mut meta) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::HeldAsShares);
    meta.share_holding.as_mut().unwrap().earmarked_shares = Some(30u8.into());
    encode_meta(&mut row, &meta).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();
    let free = || {
        fixture
            .wal
            .withdrawal_capacity(&fixture.wal.position_checkpoint(key).unwrap(), &position(100, 100))
            .unwrap()
            .available_shares()
            .clone()
    };
    assert_eq!(free(), 70u8);
    fixture.tick(MockSharePositions::new()).await;
    let (row, meta) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Enqueued);
    let holding = meta.share_holding.unwrap();
    assert_eq!(holding.retained, SEIZED);
    assert_eq!(holding.remaining(), 0u8);
    assert_eq!(holding.withdrawn, 0u8);
    assert!(holding.withdrawals.is_empty());
    assert_eq!(free(), 100u8);
}

#[tokio::test]
async fn a_row_without_a_swap_withdraws_to_the_main_account() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, false)]).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions.expect_withdraw().returning(move |_, _, _, destination, _| {
        assert_eq!(destination, liquidator());
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(WithdrawAccepted {
            accepted_at: None,
            outflow_id: "withdraw_1".to_string(),
            amount: Nat::from(SEIZED),
        })
    });
    fixture.tick(positions).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let (row, meta) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Enqueued);
    let holding = meta.share_holding.unwrap();
    assert!(holding.open.is_none());
    assert_eq!(holding.net_withdrawals(), SEIZED - 20);
    assert_eq!(holding.withdrawals[0].destination, liquidator());
    assert_eq!(holding.withdrawals[0].outflow_id, "withdraw_1");
    fixture.tick(MockSharePositions::new()).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// One row for each case of the payout check: the lookup finds nothing or fails, before or after an hour.
/// An old withdraw goes to an operator in both cases, and the withdraw always stays open.
#[tokio::test]
async fn the_payout_check_waits_an_hour_for_a_missing_or_unreadable_payout() {
    let old = PAYOUT_PARK_SECS + 1;
    #[rustfmt::skip]
    let cases = [
        // (name, lookup fails, age in seconds, status, text of the operator note)
        ("absent, young", false, 60, ResultStatus::HeldAsShares, None),
        ("absent, old", false, old, ResultStatus::OperatorRequired, Some("withdraw_1")),
        ("lookup fails, young", true, 60, ResultStatus::HeldAsShares, None),
        ("lookup fails, old", true, old, ResultStatus::OperatorRequired, Some("ledger index unreachable")),
    ];
    for (name, lookup_fails, age, status, note) in cases {
        let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
        with_accepted_withdraw(&fixture, age).await;

        fixture
            .tick(if lookup_fails { failing_lookup() } else { payout(None) })
            .await;

        let (row, wrapper) = fixture.row("7").await;
        assert_eq!(row.status, status, "{name}");
        if let Some(text) = note {
            let error = row.last_error.unwrap_or_default();
            assert!(error.contains(text), "{name}: {error}");
        }
        assert!(
            matches!(wrapper.share_holding.unwrap().open, Some(OpenWithdraw::Accepted { .. })),
            "{name}: the withdraw stays open"
        );
    }
}

/// The older row waits out a retry. A newer row of the same pool withdraws in that tick.
#[tokio::test]
async fn a_row_that_waits_leaves_the_pool_to_the_next_row() {
    let fixture = Fixture::with_rows(vec![
        held_record("7", SEIZED, 100, true),
        held_record("8", SEIZED, 200, true),
    ])
    .await;
    let (mut row, mut wrapper) = fixture.row("7").await;
    wrapper.share_holding.as_mut().unwrap().next_try_at = now_ts() + 3_600;
    encode_meta(&mut row, &wrapper).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();

    let mut positions = liquid_pool(1_000_000, 2 * SEIZED);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_8");
    fixture.tick(positions).await;

    let (_, waiting) = fixture.row("7").await;
    assert!(waiting.share_holding.unwrap().open.is_none());
    let (_, withdrawing) = fixture.row("8").await;
    assert_eq!(withdrawing.share_holding.unwrap().withdrawals.len(), 1);
}

#[tokio::test]
async fn manual_withdrawals_can_only_use_shares_outside_active_and_parked_holdings() {
    use crate::liquidation::supply_reservations::SupplyPositionKey;

    for status in [ResultStatus::HeldAsShares, ResultStatus::OperatorRequired] {
        let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
        let (mut row, mut wrapper) = fixture.row("7").await;
        row.status = status;
        wrapper.share_holding.as_mut().unwrap().earmarked_shares = Some(30u8.into());
        encode_meta(&mut row, &wrapper).unwrap();
        fixture.wal.upsert_result(row).await.unwrap();
        let key = SupplyPositionKey {
            profile: liquidator(),
            pool: pool(),
        };
        let free = fixture
            .wal
            .withdrawal_capacity(&fixture.wal.position_checkpoint(key).unwrap(), &position(100, 100))
            .unwrap();
        assert_eq!(free.available_shares(), &70u8);
        with_accepted_withdraw(&fixture, 10).await;
        let free = fixture
            .wal
            .withdrawal_capacity(&fixture.wal.position_checkpoint(key).unwrap(), &position(70, 70))
            .unwrap();
        assert_eq!(free.available_shares(), &70u8);
    }
}

#[tokio::test]
async fn a_queued_deposit_allows_the_automatic_withdrawal() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyRequest, SupplyWallet};
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    fixture
        .wal
        .insert_supply_operation(
            SupplyRequest {
                id: uuid::Uuid::new_v4().to_string(),
                pool: pool(),
                action: SupplyAction::Deposit {
                    source: SupplyWallet::Main,
                },
                amount: "1".into(),
            },
            liquidator(),
            Principal::anonymous(),
            "http://localhost:8000".into(),
        )
        .unwrap();
    let mut positions = liquid_pool(1_000_000, SEIZED);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    fixture.tick(positions).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn waiting_rows_do_not_starve_the_next_page_or_hide_an_unbounded_withdrawal() {
    let mut rows = Vec::new();
    for index in 0..HELD_ROWS_PER_TICK {
        let mut row = held_record(&(1000 + index).to_string(), SEIZED, 100, true);
        let mut wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
        wrapper.share_holding.as_mut().unwrap().next_try_at = now_ts() + 3_600;
        encode_meta(&mut row, &wrapper).unwrap();
        rows.push(row);
    }
    rows.push(held_record("7", SEIZED, 200, true));
    let fixture = Fixture::with_rows(rows).await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    accept(&mut positions, SEIZED, SEIZED, "last");
    let watcher = ShareWithdrawWatcher::new(fixture.wal.clone(), Arc::new(positions), trader(), liquidator());
    watcher.tick().await.unwrap();
    assert!(fixture.holding("7").await.open.is_none());
    assert_eq!(*watcher.totals_logged_at.lock().unwrap(), 0);
    {
        let exposure = watcher.exposure.lock().unwrap();
        let (amount, _, rows) = exposure.by_asset.values().next().unwrap();
        assert_eq!(*rows, HELD_ROWS_PER_TICK);
        assert_eq!(amount.value, Nat::from(SEIZED * HELD_ROWS_PER_TICK as u64));
    }
    watcher.tick().await.unwrap();
    assert!(*watcher.totals_logged_at.lock().unwrap() > 0);
    assert!(watcher.exposure.lock().unwrap().by_asset.is_empty());
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);

    fixture
        .wal
        .upsert_result(held_record("7", SEIZED, 200, true))
        .await
        .unwrap();
    with_submitting_withdraw(&fixture, Some((now_ts() + 120) as u64), now_ts()).await;
    fixture.make_due("1000").await;
    watcher.tick().await.unwrap();
    assert!(fixture.holding("1000").await.open.is_none());
}

#[tokio::test]
async fn dust_stays_supplied_and_stale_recovery_cannot_reopen_it() {
    let mut row = held_record("7", 100, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.share_holding.as_mut().unwrap().earmarked_shares = Some(90u8.into());
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row.clone()]).await;
    let key = crate::liquidation::supply_reservations::SupplyPositionKey {
        profile: liquidator(),
        pool: pool(),
    };
    assert_eq!(fixture.wal.position_checkpoint(key).unwrap().held, 90u8);
    fixture.tick(liquid_pool(100, 100)).await;
    let (closed, meta) = fixture.row("7").await;
    assert_eq!(closed.status, ResultStatus::Succeeded);
    assert!(meta.share_holding.unwrap().released_at.is_some());
    assert_eq!(fixture.wal.position_checkpoint(key).unwrap().held, 0u8);
    assert!(fixture.wal.save_holding(&row, &row, None).await.is_err());
    fixture.tick(MockSharePositions::new()).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Succeeded);
}

#[tokio::test]
async fn a_duplicate_signed_attempt_rolls_back_the_holding_update() {
    use crate::persistance::HoldingAttempt;

    let row = held_record("7", SEIZED, 1, true);
    let fixture = Fixture::with_rows(vec![row.clone()]).await;
    let attempt = HoldingAttempt {
        id: ic_agent::RequestId::new(&[5; 32]),
        profile: liquidator(),
        pool: pool(),
        destination: trader(),
        expiry: 1_000,
    };
    fixture
        .wal
        .track_withdrawal(
            attempt.id,
            attempt.profile,
            attempt.pool,
            attempt.destination,
            attempt.expiry,
        )
        .unwrap();
    let mut next = row.clone();
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.share_holding.as_mut().unwrap().withdrawal_ingress = Some(attempt.id);
    encode_meta(&mut next, &meta).unwrap();
    assert!(fixture.wal.save_holding(&row, &next, Some(attempt)).await.is_err());
    assert_eq!(fixture.row("7").await.0.meta_json, row.meta_json);
}

#[tokio::test]
async fn capped_partial_withdrawals_use_only_the_remaining_earmark_after_restart() {
    let index = Nat::from(liquidium_pipeline_core::ray_math::RAY) * 3u8 / 2u8;
    let mut row = held_record("7", 600, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.share_holding.as_mut().unwrap().earmarked_shares = Some(400u16.into());
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row]).await;
    for (liquidity, ask, accepted, shares, id) in [
        (300, 300, 200, 266u64, "first"),
        (200, 200, 200, 132, "second"),
        (900, 198, 198, 0, "last"),
    ] {
        let mut positions = indexed_pool(liquidity, 1_000, Some(index.clone()));
        accept(&mut positions, ask, accepted, id);
        fixture.tick(positions).await;
        assert_eq!(fixture.holding("7").await.earmarked_shares, Some(shares.into()));
    }
    let holding = fixture.holding("7").await;
    assert_eq!(holding.withdrawn, 598u64);
    assert_eq!(holding.withdrawals.len(), 3);
    for (slice, (id, amount)) in holding
        .withdrawals
        .iter()
        .zip([("first", 200u64), ("second", 200), ("last", 198)])
    {
        assert_eq!(slice.outflow_id, id);
        assert_eq!(slice.amount, amount);
        assert_eq!(slice.destination, trader());
        assert_eq!(slice.pool, pool());
        assert_eq!(slice.ledger, ledger_of(&token("ckBTC", 10)).unwrap());
        assert_eq!(slice.net(), amount - 20);
        assert!(slice.accepted_at > 0);
    }
    assert_eq!(holding.arrived, 0u8);
    assert_eq!(holding.net_withdrawals(), 538u64);
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn a_sub_threshold_earmark_returns_to_supply_without_spending_other_shares() {
    let mut row = held_record("7", 110, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.share_holding.as_mut().unwrap().earmarked_shares = Some(60u8.into());
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row]).await;
    let index = Nat::from(liquidium_pipeline_core::ray_math::RAY) * 3u8 / 2u8;
    fixture.tick(indexed_pool(1_000, 1_000, Some(index))).await;
    let holding = fixture.holding("7").await;
    assert_eq!(holding.written_off, 110u8);
    assert!(holding.last_note.unwrap().contains("0.0000009"));
    assert_eq!(holding.withdrawn, 0u8);
    assert_eq!(holding.arrived, 0u8);
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Succeeded);
}

#[test]
fn capped_recovery_retires_only_the_accepted_shares_at_the_saved_index() {
    let mut holding = ShareHolding::new(liquidator(), pool(), 100u8.into(), 1);
    holding.earmarked_shares = Some(100u8.into());
    holding.withdrawal_index = Some(liquidium_pipeline_core::ray_math::RAY.into());
    let mut restored: ShareHolding = serde_json::from_slice(&serde_json::to_vec(&holding).unwrap()).unwrap();
    restored.accept_debit(&90u8.into());
    assert_eq!(restored.remaining(), 10u8);
    assert_eq!(restored.earmarked_shares, Some(10u8.into()));
}

#[tokio::test]
async fn a_missing_position_parks_only_a_nonempty_earmark() {
    for (held, status) in [(0u8, ResultStatus::Succeeded), (120, ResultStatus::OperatorRequired)] {
        let mut row = held_record("7", 120, 1, true);
        let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
        meta.share_holding.as_mut().unwrap().earmarked_shares = Some(held.into());
        encode_meta(&mut row, &meta).unwrap();
        let fixture = Fixture::with_rows(vec![row]).await;
        fixture.tick(liquid_pool(1_000, 0)).await;
        assert_eq!(fixture.row("7").await.0.status, status);
        assert_eq!(fixture.holding("7").await.withdrawn, 0u8);
    }
}

#[tokio::test]
async fn dust_after_an_unpaid_closed_withdrawal_does_not_count_as_success() {
    let mut row = held_record("7", 300, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    let holding = meta.share_holding.as_mut().unwrap();
    holding.withdrawn = 199u8.into();
    holding.earmarked_shares = Some(67u8.into());
    holding.unresolved_payouts.push(crate::persistance::ClosedPayout {
        outflow_id: "missing".into(),
        amount: 199u8.into(),
        after_index: 5,
        reason: "unpaid".into(),
    });
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row]).await;
    let index = Nat::from(liquidium_pipeline_core::ray_math::RAY) * 3u8 / 2u8;
    fixture.tick(indexed_pool(1_000, 1_000, Some(index))).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::FailedPermanent);
    assert_eq!(fixture.holding("7").await.arrived, 0u8);
}

#[test]
fn a_recovered_capped_icp_withdrawal_debits_once_at_event_time() {
    let row = held_record("7", 600, 1, true);
    let mut holding = decode_receipt_wrapper(&row).unwrap().unwrap().share_holding.unwrap();
    holding.open = Some(OpenWithdraw::Submitting {
        amount: 600u16.into(),
        shares_before: 600u16.into(),
        expiry_timestamp: Some(200),
        after_index: 42,
        at: 140,
    });
    let accepted = WithdrawAccepted {
        accepted_at: Some(165),
        outflow_id: "capped".into(),
        amount: 500u16.into(),
    };
    let icp = ChainToken::Icp {
        ledger: p(crate::utils::ICP_LEDGER_PRINCIPAL),
        symbol: "ICP".into(),
        decimals: 8,
        fee: 10u8.into(),
    };
    holding.record_withdrawal(&accepted, &icp, trader(), 800).unwrap();
    assert_eq!(holding.withdrawals[0].accepted_at, 165);
    assert_eq!(holding.withdrawals[0].net(), 490u16);
    let saved = holding.clone();
    assert!(holding.record_withdrawal(&accepted, &icp, trader(), 900).is_err());
    assert_eq!(holding, saved);
    assert_eq!(holding.withdrawn, 500u16);
}
