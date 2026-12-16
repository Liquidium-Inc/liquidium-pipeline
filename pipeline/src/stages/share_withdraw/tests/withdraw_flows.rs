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
async fn a_held_row_is_withdrawn_and_enqueued_with_the_arrived_amount() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;

    // Leaves the surplus supplied even for the only held row.
    let mut positions = liquid_pool(1_000_000, SEIZED + 50);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    fixture.tick(positions).await;

    let (row, _) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::HeldAsShares);
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Accepted { ref outflow_id, after_index: 500, .. }) if outflow_id == "withdraw_1"
    ));

    // The payout is not on the ledger yet. The row stays held, and no new withdraw starts.
    fixture.tick(payout(None)).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);

    // The pool paid the withdraw minus two ledger fees.
    let mut arrival = MockSharePositions::new();
    arrival.expect_arrived().times(1).returning(|query| {
        assert_eq!(query.outflow_id, "withdraw_1");
        assert_eq!(query.pool, pool());
        assert_eq!(query.destination, trader());
        assert_eq!(query.after_index, 500);
        assert_eq!(query.min_amount, Nat::from(SEIZED - 30));
        assert_eq!(query.max_amount, Nat::from(SEIZED));
        Ok(Some(Nat::from(SEIZED - 20)))
    });
    fixture.tick(arrival).await;

    let (row, wrapper) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Enqueued);
    let liquidation = wrapper.receipt.liquidation_result.unwrap();
    assert_eq!(liquidation.amounts.collateral_received, Nat::from(SEIZED - 20));
    let holding = wrapper.share_holding.unwrap();
    assert_eq!(holding.seized, Nat::from(SEIZED));
    assert_eq!(holding.arrived, Nat::from(SEIZED - 20));
    assert_eq!(holding.interest(), Nat::from(0u8));
    assert!(holding.released_at.is_some());
    assert_eq!(holding.open, None);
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
    fixture.tick(payout(Some(39_980))).await;

    let holding = fixture.holding("7").await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
    assert_eq!(holding.remaining(), Nat::from(60_000u64));
    assert_eq!(holding.arrived, Nat::from(39_980u64));

    // Withdraws only the recorded rest, leaving the surplus supplied.
    let mut positions = liquid_pool(1_000_000, 60_010);
    accept(&mut positions, 60_000, 60_000, "withdraw_2");
    fixture.tick(positions).await;
    fixture.tick(payout(Some(59_980))).await;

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
    fixture.tick(payout(Some(39_980))).await;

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
async fn an_unknown_outcome_is_retried_only_with_proof_that_the_call_did_not_run() {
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

    let unchanged = || {
        let mut positions = MockSharePositions::new();
        positions
            .expect_confirmed_position()
            .returning(|_, _, _| Ok(position(SEIZED + 1, SHARES)));
        positions.expect_withdraw().times(0);
        positions
    };
    // The request can still run until its expiry, so the same share count proves nothing yet.
    fixture
        .age_open_withdraw("7", WITHDRAW_EXPIRY_SECS + CLOCK_MARGIN_SECS - 5)
        .await;
    fixture.tick(unchanged()).await;
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));

    // After the expiry, the same share count proves that the call did not run, and the row is free again.
    fixture.age_open_withdraw("7", 10).await;
    fixture.tick(unchanged()).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
    assert_eq!(fixture.holding("7").await.open, None);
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
    positions
        .expect_confirmed_position()
        .times(1)
        .returning(|_, _, _| Ok(position(SEIZED, SHARES)));
    positions.expect_withdraw().times(0);

    fixture.tick(positions).await;

    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));
    assert!(fixture.holding("8").await.open.is_none());
}

/// Keeps an unchanged read that began before the deadline, then clears the intent after a fresh read.
#[tokio::test]
async fn an_unchanged_reply_after_the_deadline_does_not_make_an_early_read_safe() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let deadline = now_ts() + 2;
    with_submitting_withdraw(&fixture, Some((deadline - CLOCK_MARGIN_SECS) as u64), now_ts() - 181).await;
    let mut early = MockSharePositions::new();
    early.expect_confirmed_position().times(1).returning(move |_, _, _| {
        assert!(now_ts() <= deadline, "the position read must start before the deadline");
        std::thread::sleep(Duration::from_secs(3));
        assert!(now_ts() > deadline, "the reply must arrive after the deadline");
        Ok(position(SEIZED, SHARES))
    });
    early.expect_withdraw().times(0);

    fixture.tick(early).await;

    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));
    let mut fresh = MockSharePositions::new();
    fresh
        .expect_confirmed_position()
        .times(1)
        .returning(|_, _, _| Ok(position(SEIZED, SHARES)));
    fresh.expect_withdraw().times(0);
    fixture.tick(fresh).await;
    assert!(fixture.holding("7").await.open.is_none());
}

/// Parks a legacy intent without guessing its signed expiry, and keeps its open withdraw.
#[tokio::test]
async fn an_unknown_withdraw_without_a_saved_expiry_needs_an_operator() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    with_submitting_withdraw(&fixture, None, now_ts() - 8 * 86_400).await;
    let mut positions = MockSharePositions::new();
    positions
        .expect_confirmed_position()
        .returning(|_, _, _| Ok(position(SEIZED, SHARES)));
    positions.expect_withdraw().times(0);

    fixture.tick(positions).await;

    assert_eq!(fixture.row("7").await.0.status, ResultStatus::OperatorRequired);
    assert!(matches!(
        fixture.holding("7").await.open,
        Some(OpenWithdraw::Submitting { .. })
    ));
}

#[tokio::test]
async fn an_unknown_outcome_with_a_smaller_position_goes_to_an_operator() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(|_, _, _, _, _| Err(WithdrawFailure::Ambiguous("timeout".to_string())));
    fixture.tick(positions).await;

    let mut emptied = MockSharePositions::new();
    emptied
        .expect_confirmed_position()
        .returning(|_, _, _| Ok(position(0, 0)));
    emptied.expect_withdraw().times(0);
    fixture.tick(emptied).await;
    let (row, _) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::OperatorRequired);
    assert!(row.last_error.unwrap().contains("not known"));
}

/// A small withdraw ran, and interest then made the value larger than before. Only the share count shows the withdraw.
#[tokio::test]
async fn interest_does_not_hide_a_withdraw_that_ran() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions
        .expect_withdraw()
        .times(1)
        .returning(|_, _, _, _, _| Err(WithdrawFailure::Ambiguous("timeout".to_string())));
    fixture.tick(positions).await;

    let mut grown = MockSharePositions::new();
    grown
        .expect_confirmed_position()
        .returning(|_, _, _| Ok(position(SEIZED + 5, SHARES - 1)));
    grown.expect_withdraw().times(0);
    fixture.tick(grown).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::OperatorRequired);
}

/// The payout of a parked row can still arrive. Until then, no other row of the pool starts a withdraw.
#[tokio::test]
async fn a_parked_row_with_an_open_withdraw_keeps_its_pool_busy() {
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

    let mut positions = MockSharePositions::new();
    positions.expect_available_liquidity().times(0);
    positions.expect_withdraw().times(0);
    fixture.tick(positions).await;
    assert_eq!(fixture.holding("8").await.open, None);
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

    // The older row goes first, with its own amount. The position also holds the shares of the other row.
    let mut positions = liquid_pool(1_000_000, SEIZED + 30_000);
    accept(&mut positions, SEIZED, SEIZED, "withdraw_1");
    fixture.tick(positions).await;
    assert!(fixture.holding("7").await.open.is_some());
    assert_eq!(fixture.holding("8").await.open, None);

    fixture.tick(payout(Some(SEIZED - 20))).await;
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);

    let mut positions = liquid_pool(1_000_000, 30_000);
    accept(&mut positions, 30_000, 30_000, "withdraw_2");
    fixture.tick(positions).await;
    assert!(fixture.holding("8").await.open.is_some());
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
async fn a_row_without_a_swap_withdraws_to_the_main_account() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, false)]).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut positions = liquid_pool(1_000_000, SEIZED);
    positions.expect_withdraw().returning(move |_, _, _, destination, _| {
        assert_eq!(destination, liquidator());
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(WithdrawAccepted {
            outflow_id: "withdraw_1".to_string(),
            amount: Nat::from(SEIZED),
        })
    });
    fixture.tick(positions).await;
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
    assert!(matches!(
        withdrawing.share_holding.unwrap().open,
        Some(OpenWithdraw::Accepted { .. })
    ));
}

#[tokio::test]
async fn manual_withdrawals_refuse_reserved_shares_but_deposits_can_add_supply() {
    let fixture = Fixture::with_rows(vec![held_record("7", SEIZED, 100, true)]).await;
    assert!(fixture.wal.liquidation_supply_busy(pool(), false).unwrap());
    assert!(!fixture.wal.liquidation_supply_busy(pool(), true).unwrap());
    with_accepted_withdraw(&fixture, 10).await;
    assert!(fixture.wal.liquidation_supply_busy(pool(), true).unwrap());
}

#[tokio::test]
async fn parked_liquidation_shares_remain_reserved_for_manual_withdrawals() {
    let mut row = held_record("7", SEIZED, 100, true);
    row.status = ResultStatus::OperatorRequired;
    let fixture = Fixture::with_rows(vec![row]).await;
    assert!(fixture.wal.liquidation_supply_busy(pool(), false).unwrap());
}

#[tokio::test]
async fn a_manual_supply_operation_keeps_the_automatic_withdrawal_waiting() {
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
    fixture.tick(MockSharePositions::new()).await;
    assert!(fixture.holding("7").await.open.is_none());
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::HeldAsShares);
}
