use std::time::Duration;

use candid::Encode;
use diesel::{Connection, SqliteConnection, connection::SimpleConnection, prelude::*, sql_types::Text};
use ic_agent::agent::signed::SignedUpdate;
use liquidium_pipeline_core::{
    ray_math::RAY,
    types::{
        lending_bindings::ProtocolError as SupplyRefusal,
        protocol_types::{
            LendingPositionView, LiquidationSupplyFunding, SignedLiquidateFromSupplyRequest,
            SupplyFundedLiquidationResult,
        },
    },
};

use super::super::supply_submission::{SupplyRejection, SupplySubmissionError};
use super::super::execution_support::affected_supply_pools;
use super::supply_authorization::{expect_link, expect_pause, funding_profile, mock_signer, supply_request};
use super::*;
use crate::{
    liquidation::supply_lock,
    persistance::{LiquidationIntentConflict, LiquidationIntentStatus, ResultStatus, WalStore, sqlite::SqliteWalStore},
    wal::decode_receipt_wrapper,
};

fn preflight_agent() -> (MockPipelineAgent, Principal) {
    let (mut agent, caller) = mock_signer(true, 2);
    expect_pause(&mut agent, false);
    expect_link(&mut agent, caller, Some(funding_profile()));
    agent
        .expect_call_query::<Option<LendingPositionView>>()
        .withf(|_, name, _| name == "get_position")
        .returning(|_, _, _| Ok(Some(test_supply_balance())));
    agent
        .expect_call_update::<Option<LendingPositionView>>()
        .withf(|_, name, _| name == "get_position")
        .returning(|_, _, _| Ok(Some(test_supply_balance())));
    (agent, caller)
}

fn test_supply_balance() -> LendingPositionView {
    let shares = supply_request().liquidation.debt_amount * 2u8;
    LendingPositionView {
        deposited_native_now: shares.clone(),
        deposit_scaled: shares,
        lending_index_now: Some(RAY.into()),
    }
}

fn executor<D: LiquidationIntentStore>(
    agent: MockPipelineAgent,
    caller: Principal,
    store: Arc<D>,
) -> BasicExecutor<MockPipelineAgent, D> {
    BasicExecutor::new(
        Arc::new(agent),
        Account::from(caller),
        lending_canister(),
        store,
        Arc::new(ApprovalState::new()),
        FundingConfig::parse(None, None, None, None).unwrap(),
    )
}

async fn submit_through_admission<D: LiquidationIntentStore>(
    executor: &BasicExecutor<MockPipelineAgent, D>,
    request: &ExecutorRequest,
) -> Result<ExecutionReceipt, SupplySubmissionError> {
    let pools = affected_supply_pools(request);
    executor.reserve_and_submit_supply(request, &pools).await
}

fn reply(status: TransferStatus) -> SupplyFundedLiquidationResult {
    let mut liquidation = make_liquidation_result(42);
    liquidation.amounts.debt_repaid = Nat::from(1_000u64);
    liquidation.amounts.collateral_received = Nat::from(2_000u64);
    liquidation.status = match &status {
        TransferStatus::Pending => LiquidationStatus::CoreExecuted,
        TransferStatus::Failed(reason) => LiquidationStatus::CollateralTransferFailed(reason.clone()),
        TransferStatus::Success => LiquidationStatus::Success,
    };
    liquidation.collateral_tx.status = status;
    SupplyFundedLiquidationResult {
        liquidation,
        funding: LiquidationSupplyFunding {
            funding_profile: funding_profile(),
            burned_supply_shares: Nat::from(705u64),
        },
    }
}

#[derive(QueryableByName)]
struct SavedIngress {
    #[diesel(sql_type = Text)]
    signed_update_json: String,
    #[diesel(sql_type = Text)]
    request_json: String,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn two_fitting_liquidations_reach_ingress_together_and_timeouts_keep_only_their_amounts() {
    use std::sync::{Condvar, Mutex};
    let db = tempfile::NamedTempFile::new().unwrap();
    let store = Arc::new(SqliteWalStore::new(db.path().to_str().unwrap()).unwrap());
    let gate = Arc::new((Mutex::new(0), Condvar::new()));
    let mut tasks = Vec::new();
    let pool = Principal::self_authenticating(b"two concurrent supply liquidations");
    for seed in [11, 12] {
        let mut request = supply_request();
        request.liquidation.borrower = Principal::self_authenticating([seed]);
        request.liquidation.debt_pool_id = pool;
        let (mut agent, caller) = preflight_agent();
        let gate = gate.clone();
        agent.expect_call_signed_update().once().returning(move |_| {
            tokio::task::block_in_place(|| {
                let (count, ready) = &*gate;
                let mut arrived = count.lock().unwrap();
                *arrived += 1;
                ready.notify_all();
                let (_arrived, result) = ready
                    .wait_timeout_while(arrived, Duration::from_secs(5), |arrived| *arrived < 2)
                    .unwrap();
                assert!(
                    !result.timed_out(),
                    "both funded requests must reach ingress before either returns"
                );
            });
            Err("ambiguous timeout".into())
        });
        let exec = executor(agent, caller, store.clone());
        tasks.push(tokio::spawn(async move { exec.process(&vec![request]).await.unwrap() }));
    }
    for task in tasks {
        assert!(matches!(
            task.await.unwrap()[0].status,
            ExecutionStatus::LiquidationCallFailed(_)
        ));
    }
    assert_eq!(store.list_ambiguous_supply().await.unwrap().len(), 2);

    let mut oversized = supply_request();
    oversized.liquidation.borrower = Principal::self_authenticating([13]);
    oversized.liquidation.debt_pool_id = pool;
    let (agent, caller) = preflight_agent();
    let result = executor(agent, caller, store).process(&vec![oversized]).await.unwrap();
    assert!(matches!(result[0].status, ExecutionStatus::FailedLiquidation(_)));
}

#[tokio::test]
async fn persists_the_exact_ingress_before_sending_and_keeps_repayment_when_payout_is_pending_or_failed() {
    for (status, shares, same_pool, row_status) in [
        (TransferStatus::Pending, false, false, ResultStatus::WaitingCollateral),
        (
            TransferStatus::Failed("delivery delayed".into()),
            false,
            false,
            ResultStatus::WaitingCollateral,
        ),
        (TransferStatus::Success, false, false, ResultStatus::Enqueued),
        (TransferStatus::Success, true, false, ResultStatus::HeldAsShares),
        (TransferStatus::Success, true, true, ResultStatus::HeldAsShares),
    ] {
        let db = tempfile::NamedTempFile::new().unwrap();
        let path = db.path().to_str().unwrap().to_string();
        let store = Arc::new(SqliteWalStore::new(&path).unwrap());
        let (mut agent, caller) = preflight_agent();
        let mut request = supply_request();
        request.liquidation.collateral_share_receiver = shares.then(funding_profile);
        let debt_pool = Principal::self_authenticating(b"supply ingress lock test debt pool");
        request.liquidation.debt_pool_id = debt_pool;
        let collateral_pool = if same_pool {
            debt_pool
        } else {
            Principal::self_authenticating(b"supply execution test collateral")
        };
        request.liquidation.collateral_pool_id = collateral_pool;
        let mut expected = reply(status);
        expected.liquidation.change_tx.status = TransferStatus::Pending;
        if shares {
            expected.liquidation.collateral_share_receiver = Some(funding_profile());
            expected.liquidation.amounts.collateral_received = Nat::from(0u8);
            expected.liquidation.amounts.collateral_received_as_shares_native = Some(Nat::from(2_000u64));
        }
        let reply = Encode!(&Ok::<_, SupplyRefusal>(&expected)).unwrap();
        agent.expect_call_signed_update().once().returning(move |update| {
            assert!(supply_lock::acquire(debt_pool).now_or_never().is_some());
            assert!(supply_lock::acquire(collateral_pool).now_or_never().is_some());
            let mut reader = SqliteConnection::establish(&path).unwrap();
            let saved = diesel::sql_query(
                "SELECT signed_update_json, request_json FROM liquidation_supply_ingress \
                 JOIN liquidation_intents USING (intent_id) JOIN liquidation_supply_reservations USING (intent_id) \
                 WHERE request_id = ? AND status = 0",
            )
            .bind::<Text, _>(update.request_id.to_string())
            .get_result::<SavedIngress>(&mut reader)
            .unwrap();
            let recorded: SignedUpdate = serde_json::from_str(&saved.signed_update_json).unwrap();
            let planned: ExecutorRequest = serde_json::from_str(&saved.request_json).unwrap();
            assert_eq!(recorded.signed_update, update.signed_update);
            assert_eq!(recorded.request_id, update.request_id);
            assert_eq!(recorded.sender, caller);
            assert_eq!(recorded.canister_id, lending_canister());
            assert_eq!(recorded.method_name, "liquidate_from_supply");
            let (profile, auth) = Decode!(&recorded.arg, Principal, SignedLiquidateFromSupplyRequest).unwrap();
            assert_eq!(planned.funding, SelectedFunding::Supply { profile });
            assert_eq!(auth.data.funding_profile, profile);
            assert_eq!(auth.data.liquidation, planned.liquidation);
            assert_eq!(auth.data.min_collateral_amount, planned.min_collateral_amount);
            assert_eq!(recorded.ingress_expiry, auth.data.expiry_timestamp * 1_000_000_000);
            Ok(reply.clone())
        });

        let executor = executor(agent, caller, store.clone());
        let requests = vec![request.clone()];
        let mut receipts = tokio::time::timeout(Duration::from_secs(5), executor.process(&requests))
            .await
            .unwrap()
            .unwrap();
        let receipt = receipts.pop().unwrap();
        assert!(receipt.change_received);
        expected.liquidation.supply_funding = Some(expected.funding);
        assert_eq!(receipt.liquidation_result.as_ref(), Some(&expected.liquidation));
        let accepted = store.intent_for_liquidation("42").await.unwrap().unwrap();
        assert_eq!(accepted.status, LiquidationIntentStatus::Accepted);
        let row = store.get_result("42").await.unwrap().unwrap();
        assert_eq!(row.status, row_status);
        let saved = decode_receipt_wrapper(&row).unwrap().unwrap().receipt;
        assert_eq!(saved.request.funding, request.funding);
        assert_eq!(saved.liquidation_result, receipt.liquidation_result);
        let ingress = store.get_supply_ingress(&accepted.intent_id).await.unwrap().unwrap();
        assert!(
            store
                .create_supply_submitting("duplicate", &request, &ingress)
                .await
                .is_err()
        );
        assert!(store.get_intent("duplicate").await.unwrap().is_none());
    }
}

#[tokio::test]
async fn manual_supply_holds_new_supply_liquidations_before_authorization() {
    let mut request = supply_request();
    for (pays_shares, busy_pool) in [
        (false, request.liquidation.debt_pool_id),
        (true, request.liquidation.collateral_pool_id),
    ] {
        request.liquidation.collateral_share_receiver = pays_shares.then(funding_profile);
        let mut store = MockLiquidationIntentStore::new();
        store
            .expect_manual_supply_busy()
            .withf(move |pool| *pool == busy_pool)
            .once()
            .returning(|_| Ok(true));
        if pays_shares {
            let debt_pool = request.liquidation.debt_pool_id;
            store
                .expect_manual_supply_busy()
                .withf(move |pool| *pool == debt_pool)
                .returning(|_| Ok(false));
        }
        let receipts = executor(MockPipelineAgent::new(), p("2vxsx-fae"), Arc::new(store))
            .process(&vec![request.clone()])
            .await
            .unwrap();
        assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
        assert!(receipts[0].liquidation_result.is_none());
    }
}

#[tokio::test]
async fn held_collateral_in_the_debt_pool_blocks_supply_funding() {
    let request = supply_request();
    let db = tempfile::NamedTempFile::new().unwrap();
    let store = Arc::new(SqliteWalStore::new(db.path().to_str().unwrap()).unwrap());
    let mut wallet = request.clone();
    wallet.funding = SelectedFunding::Wallet;
    wallet.liquidation.borrower = Principal::self_authenticating(b"held collateral borrower");
    wallet.liquidation.collateral_pool_id = request.liquidation.debt_pool_id;
    wallet.liquidation.collateral_share_receiver = Some(funding_profile());
    let mut result = reply(TransferStatus::Success).liquidation;
    result.collateral_share_receiver = Some(funding_profile());
    result.amounts.collateral_received = 0u8.into();
    result.amounts.collateral_received_as_shares_native = Some(100u8.into());
    store.create_submitting("credit", &wallet).await.unwrap();
    store
        .mark_accepted("credit", "42", &ExecutionReceipt::from_result(wallet, result))
        .await
        .unwrap();
    let (agent, caller) = preflight_agent();
    let receipts = executor(agent, caller, store).process(&vec![request]).await.unwrap();
    assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
}

#[tokio::test]
async fn a_failed_intent_write_prevents_any_signed_update() {
    let (agent, caller) = preflight_agent();
    let mut store = MockLiquidationIntentStore::new();
    store
        .expect_supply_ceiling_needs_reconciliation()
        .once()
        .returning(|_| Ok(false));
    store
        .expect_create_reserved_supply_submitting()
        .once()
        .returning(|_, _, _, _| Err(anyhow::anyhow!("disk full")));
    let executor = executor(agent, caller, Arc::new(store));
    let result = submit_through_admission(&executor, &supply_request()).await;
    assert!(matches!(result, Err(SupplySubmissionError::SaveIntent { .. })));
}

#[tokio::test]
async fn unresolved_supply_blocks_replacements_across_restart() {
    let db = tempfile::NamedTempFile::new().unwrap();
    let path = db.path().to_str().unwrap();
    let store = Arc::new(SqliteWalStore::new(path).unwrap());
    let supply = supply_request();
    let (mut agent, caller) = preflight_agent();
    let reader = store.clone();
    let mut wallet = supply.clone();
    wallet.funding = SelectedFunding::Wallet;
    let concurrent_wallet = wallet.clone();
    agent.expect_call_signed_update().once().returning(move |_| {
        let error =
            futures::executor::block_on(reader.create_submitting("concurrent-wallet", &concurrent_wallet)).unwrap_err();
        assert!(matches!(
            error.downcast_ref::<LiquidationIntentConflict>(),
            Some(LiquidationIntentConflict::Position { .. })
        ));
        Err("update timeout".into())
    });
    let watchdog = Arc::new(RecordingWatchdog::default());
    let receipts = executor(agent, caller, store.clone())
        .with_watchdog(watchdog.clone())
        .process(&vec![supply.clone()])
        .await
        .unwrap();
    assert!(matches!(receipts[0].status, ExecutionStatus::LiquidationCallFailed(_)));
    let intent_id = store.list_ambiguous().await.unwrap().pop().unwrap().intent_id;
    assert_eq!(
        *watchdog.0.lock().unwrap(),
        vec![(intent_id.clone(), "supply-liquidation-unanswered".into())]
    );
    drop(store);

    let store = Arc::new(SqliteWalStore::new(path).unwrap());
    let wallet_receipts = executor(MockPipelineAgent::new(), caller, store.clone())
        .process(&vec![wallet])
        .await
        .unwrap();
    assert!(matches!(
        wallet_receipts[0].status,
        ExecutionStatus::FailedLiquidation(_)
    ));

    let mut other_position = supply;
    other_position.liquidation.borrower = Principal::self_authenticating(b"another borrower");
    other_position.funding = SelectedFunding::Wallet;
    store.create_submitting("other-wallet", &other_position).await.unwrap();
    assert_eq!(store.list_ambiguous().await.unwrap().len(), 1);
    assert!(store.get_supply_ingress(&intent_id).await.unwrap().is_some());
}

#[tokio::test]
async fn unresolved_wallet_holds_supply_on_the_same_position_until_resolved() {
    let db = tempfile::NamedTempFile::new().unwrap();
    let store = Arc::new(SqliteWalStore::new(db.path().to_str().unwrap()).unwrap());
    let mut wallet = supply_request();
    wallet.funding = SelectedFunding::Wallet;
    store.create_submitting("wallet", &wallet).await.unwrap();
    store.mark_ambiguous("wallet", "update timeout", None).await.unwrap();
    store.create_submitting("wallet-retry", &wallet).await.unwrap();
    store.mark_failed("wallet-retry", None, None, "refused").await.unwrap();

    let (agent, caller) = preflight_agent();
    let blocked_executor = executor(agent, caller, store.clone());
    let error = submit_through_admission(&blocked_executor, &supply_request())
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        SupplySubmissionError::Held(LiquidationIntentConflict::Position { intent_id }) if intent_id == "wallet"
    ));

    store
        .mark_failed("wallet", None, None, "confirmed refusal")
        .await
        .unwrap();
    let (mut agent, caller) = preflight_agent();
    let reply = Encode!(&Ok::<_, SupplyRefusal>(reply(TransferStatus::Success))).unwrap();
    agent
        .expect_call_signed_update()
        .once()
        .returning(move |_| Ok(reply.clone()));
    let executor = executor(agent, caller, store);
    submit_through_admission(&executor, &supply_request()).await.unwrap();
}

#[tokio::test]
async fn unresolved_replies_preserve_ingress_and_typed_refusals_close_the_intent() {
    let mut wrong_profile = reply(TransferStatus::Success);
    wrong_profile.funding.funding_profile = Principal::anonymous();
    let slippage = SupplyRefusal::NotAllowed("Liquidation slippage exceeded".into());
    for (reply, refusal) in [
        (Err("timeout".to_string()), None),
        (Ok(b"invalid candid".to_vec()), None),
        (Ok(Encode!(&Ok::<_, SupplyRefusal>(wrong_profile)).unwrap()), None),
        (
            Ok(Encode!(&Err::<SupplyFundedLiquidationResult, _>(
                SupplyRefusal::InsufficientFunds
            ))
            .unwrap()),
            Some(SupplyRefusal::InsufficientFunds),
        ),
        (
            Ok(Encode!(&Err::<SupplyFundedLiquidationResult, _>(slippage.clone())).unwrap()),
            Some(slippage),
        ),
    ] {
        let db = tempfile::NamedTempFile::new().unwrap();
        let store = Arc::new(SqliteWalStore::new(db.path().to_str().unwrap()).unwrap());
        let (mut agent, caller) = preflight_agent();
        agent
            .expect_call_signed_update()
            .once()
            .returning(move |_| reply.clone());
        let executor = executor(agent, caller, store.clone());
        let result = submit_through_admission(&executor, &supply_request()).await;
        let (intent_id, status) = match result.unwrap_err() {
            SupplySubmissionError::Rejected {
                intent_id,
                reason: SupplyRejection::Canister(reason),
                journal_error: None,
            } if refusal.is_some() => {
                assert_eq!(Some(*reason), refusal);
                (intent_id, LiquidationIntentStatus::Failed)
            }
            SupplySubmissionError::Ambiguous {
                intent_id,
                journal_error: None,
                ..
            } if refusal.is_none() => (intent_id, LiquidationIntentStatus::Ambiguous),
            other => panic!("unexpected outcome: {other:?}"),
        };
        assert_eq!(store.get_intent(&intent_id).await.unwrap().unwrap().status, status);
        assert!(store.get_supply_ingress(&intent_id).await.unwrap().is_some());
        assert!(store.get_result("42").await.unwrap().is_none());
    }
}

#[tokio::test]
async fn failed_supply_queue_insert_keeps_the_accepted_receipt_for_recovery() {
    let db = tempfile::NamedTempFile::new().unwrap();
    let path = db.path().to_str().unwrap();
    let store = Arc::new(SqliteWalStore::new(path).unwrap());
    SqliteConnection::establish(path)
        .unwrap()
        .batch_execute(
            "CREATE TRIGGER reject_handoff BEFORE INSERT ON liquidation_results
             BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END;",
        )
        .unwrap();
    let (mut agent, caller) = preflight_agent();
    let reply = Encode!(&Ok::<_, SupplyRefusal>(reply(TransferStatus::Pending))).unwrap();
    agent
        .expect_call_signed_update()
        .once()
        .returning(move |_| Ok(reply.clone()));
    let watchdog = Arc::new(RecordingWatchdog::default());
    let executor = executor(agent, caller, store.clone()).with_watchdog(watchdog.clone());
    let error = submit_through_admission(&executor, &supply_request())
        .await
        .unwrap_err();
    let SupplySubmissionError::AcceptedHandoffFailed(error) = error else {
        panic!("unexpected outcome: {error:?}");
    };
    assert_eq!(error.liquidation_id, "42");
    let intent_id = error.intent_id;

    let saved = store.get_intent(&intent_id).await.unwrap().unwrap();
    assert_eq!(saved.status, LiquidationIntentStatus::Ambiguous);
    assert_eq!(saved.liquidation_id.as_deref(), Some("42"));
    let receipt: ExecutionReceipt = serde_json::from_str(&saved.receipt_json.unwrap()).unwrap();
    let liquidation = receipt.liquidation_result.unwrap();
    assert_eq!(liquidation.amounts.debt_repaid, Nat::from(1_000u64));
    assert_eq!(liquidation.supply_funding.unwrap().funding_profile, funding_profile());
    assert_eq!(liquidation.collateral_tx.status, TransferStatus::Pending);
    assert!(store.get_supply_ingress(&intent_id).await.unwrap().is_some());
    assert!(store.get_result("42").await.unwrap().is_none());
    assert_eq!(
        *watchdog.0.lock().unwrap(),
        vec![(intent_id, "persist-liquidation-result".into())]
    );
}
