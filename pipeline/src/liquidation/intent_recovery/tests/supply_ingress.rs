use std::sync::Arc;

use candid::Encode;
use diesel::{Connection, RunQueryDsl, SqliteConnection, connection::SimpleConnection, sql_types::Text};
use ic_agent::{
    Agent,
    agent::{RejectCode, RejectResponse, ReplyResponse, RequestStatusResponse, signed::SignedUpdate},
    identity::BasicIdentity,
};
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::MockLedgerHistoryBackend, lending::sign_supply_liquidation,
    pipeline_agent::MockPipelineAgent,
};
use liquidium_pipeline_core::types::{
    lending_bindings::ProtocolError,
    protocol_types::{
        IcpCallerAuth, LendingSignature, LiquidateFromSupplyRequest, LiquidationSupplyFunding,
        SignedLiquidateFromSupplyRequest, SupplyFundedLiquidationResult,
    },
};

use super::super::{IntentRecovery, RecoverySummary};
use super::*;
use crate::{
    liquidation::{
        funding_policy::SelectedFunding,
        share_position_adapter::{MockSharePositions, SharePosition, WithdrawAccepted},
    },
    persistance::{LiquidationIntentStatus, LiquidationIntentStore, ResultStatus, WalStore, sqlite::SqliteWalStore},
    stages::share_withdraw_watcher::ShareWithdrawWatcher,
    utils::now_ts,
    wal::{decode_receipt_wrapper, encode_meta},
};

const INTENT_ID: &str = "supply-intent";
const LIQUIDATION_ID: u128 = 42;

struct SupplyRecoveryFixture {
    file: tempfile::NamedTempFile,
    store: Arc<SqliteWalStore>,
    request: ExecutorRequest,
    update: SignedUpdate,
}

impl SupplyRecoveryFixture {
    async fn interrupted(pays_shares: bool) -> Self {
        Self::interrupted_at(pays_shares, now_ts() as u64 + 120).await
    }

    async fn interrupted_at(pays_shares: bool, expiry: u64) -> Self {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let mut request = request(false);
        let profile = Principal::self_authenticating(b"supply funding profile");
        request.funding = SelectedFunding::Supply { profile };
        request.liquidation.collateral_share_receiver = pays_shares.then_some(profile);
        request.min_collateral_amount = Nat::from(1u8);
        let update = sign_at(&request, expiry);
        store
            .create_supply_submitting(INTENT_ID, &request, &update)
            .await
            .unwrap();
        assert_eq!(
            store
                .recover_submitting_as_ambiguous("process restarted")
                .await
                .unwrap(),
            1
        );
        Self {
            file,
            store,
            request,
            update,
        }
    }

    fn accepted_reply(&self, status: TransferStatus) -> SupplyFundedLiquidationResult {
        let receiver = self.request.liquidation.collateral_share_receiver;
        let mut liquidation = result(LIQUIDATION_ID, receiver);
        if receiver.is_some() {
            liquidation.amounts.collateral_received_as_shares_native =
                Some(liquidation.amounts.collateral_received.clone());
            liquidation.amounts.collateral_received = Nat::from(0u8);
        }
        liquidation.collateral_tx.status = status;
        let SelectedFunding::Supply { profile } = self.request.funding else {
            unreachable!();
        };
        SupplyFundedLiquidationResult {
            liquidation,
            funding: LiquidationSupplyFunding {
                funding_profile: profile,
                burned_supply_shares: Nat::from(751u64),
            },
        }
    }

    async fn recover_status(&self, status: RequestStatusResponse) -> RecoverySummary {
        let request_id = self.update.request_id;
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_read_ingress_status()
            .once()
            .returning(move |canister, id| {
                assert_eq!(canister, lending());
                assert_eq!(*id, request_id);
                Ok(status.clone())
            });
        self.recover(agent).await
    }

    async fn recover(&self, agent: MockPipelineAgent) -> RecoverySummary {
        IntentRecovery::new(
            Arc::new(agent),
            self.reopen(),
            Arc::new(MockLedgerHistoryBackend::new()),
            lending(),
            liquidator(),
        )
        .resolve_ambiguous_supply()
        .await
        .unwrap()
    }

    fn reopen(&self) -> Arc<SqliteWalStore> {
        Arc::new(SqliteWalStore::new(self.file.path().to_str().unwrap()).unwrap())
    }

    async fn withdraw_tick(&self, positions: MockSharePositions) {
        ShareWithdrawWatcher::new(self.reopen(), Arc::new(positions), liquidator(), liquidator())
            .tick()
            .await
            .unwrap();
    }

    async fn status(&self) -> LiquidationIntentStatus {
        self.store.get_intent(INTENT_ID).await.unwrap().unwrap().status
    }

    fn exec_sql(&self, sql: &str) {
        SqliteConnection::establish(self.file.path().to_str().unwrap())
            .unwrap()
            .batch_execute(sql)
            .unwrap();
    }
}

fn lending() -> Principal {
    p("nja4y-2yaaa-aaaae-qddxa-cai")
}

fn signed_supply_request(request: &ExecutorRequest) -> SignedUpdate {
    sign_at(request, now_ts() as u64 + 120)
}

fn sign_at(request: &ExecutorRequest, expiry_timestamp: u64) -> SignedUpdate {
    let SelectedFunding::Supply { profile } = request.funding else {
        unreachable!();
    };
    let signer = Agent::builder()
        .with_url("http://127.0.0.1:4943")
        .with_identity(BasicIdentity::from_raw_key(&[7; 32]))
        .build()
        .unwrap();
    let authorization = SignedLiquidateFromSupplyRequest {
        data: LiquidateFromSupplyRequest {
            funding_profile: profile,
            liquidation: request.liquidation.clone(),
            min_collateral_amount: request.min_collateral_amount.clone(),
            expiry_timestamp,
        },
        signature_info: LendingSignature::IcpCaller(IcpCallerAuth {
            principal: signer.get_principal().unwrap(),
            subaccount: None,
        }),
    };
    sign_supply_liquidation(&signer, lending(), &authorization).unwrap()
}

fn share_pool_mock(liquidity: Nat, held_value: Nat) -> MockSharePositions {
    let mut positions = MockSharePositions::new();
    positions
        .expect_available_liquidity()
        .once()
        .returning(move |_| Ok(liquidity.clone()));
    positions.expect_confirmed_position().once().returning(move |_, _, ledger| {
        Ok(SharePosition {
            ledger,
            lending_index: None,
            native: held_value.clone(),
            shares: Nat::from(1_000u64),
        })
    });
    positions
}

fn wallet_history(now: u64, complete: bool, certified_at: u64) -> MockPipelineAgent {
    use liquidium_pipeline_core::types::lending_bindings::{ProtocolEvent, ProtocolEventType};
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_timed_ingress_status()
        .once()
        .return_once(move |_, _| Ok((RequestStatusResponse::Unknown, Nat::from(certified_at * 1_000_000_000))));
    let page = move |args: Vec<u8>| {
        let (start, limit): (Nat, u64) = candid::decode_args(&args).unwrap();
        let times = [now - 1100, now - 50];
        Ok(times
            .into_iter()
            .take(if complete { 2 } else { 1 })
            .enumerate()
            .map(|(index, timestamp)| {
                let id = Nat::from(index as u64);
                (
                    id.clone(),
                    ProtocolEvent {
                        id,
                        timestamp,
                        user: liquidator(),
                        event_type: ProtocolEventType::EmergencyPauseUpdated(false),
                    },
                )
            })
            .filter(|(id, _)| id >= &start)
            .take(limit as usize)
            .collect::<Vec<_>>())
    };
    agent
        .expect_call_query::<Vec<(Nat, ProtocolEvent)>>()
        .returning(move |_, _, args| page(args));
    agent
        .expect_call_update::<Vec<(Nat, ProtocolEvent)>>()
        .returning(move |_, _, args| page(args));
    agent
}

fn replied(result: Result<SupplyFundedLiquidationResult, ProtocolError>) -> RequestStatusResponse {
    RequestStatusResponse::Replied(ReplyResponse {
        arg: Encode!(&result).unwrap(),
    })
}

fn executed_event(
    id: u8,
    at: u64,
    offer: &ExecutorRequest,
    profile: Principal,
    liquidation_id: u128,
) -> liquidium_pipeline_core::types::lending_bindings::ProtocolEvent {
    use liquidium_pipeline_core::types::lending_bindings as lending;
    let request = candid::decode_one(&candid::encode_one(&offer.liquidation).unwrap()).unwrap();
    let mut result: lending::LiquidationResult =
        candid::decode_one(&candid::encode_one(result(liquidation_id, None)).unwrap()).unwrap();
    result.supply_funding = Some(lending::LiquidationSupplyFunding {
        funding_profile: profile,
        burned_supply_shares: 751u64.into(),
    });
    lending::ProtocolEvent {
        id: id.into(),
        timestamp: at,
        user: offer.liquidation.borrower,
        event_type: lending::ProtocolEventType::LiquidationExecuted { request, result },
    }
}

#[tokio::test]
async fn expired_supply_needs_an_unchanged_balance_and_no_masking_credit() {
    use liquidium_pipeline_core::types::{
        lending_bindings::{ProtocolEvent, ProtocolEventType},
        protocol_types::LendingPositionView,
    };
    use crate::liquidation::supply_reservations::SupplyPositionKey;
    for masked in [true, false] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let profile = Principal::self_authenticating(b"funding");
        let key = SupplyPositionKey {
            profile,
            pool: debt_pool(),
        };
        let mut req = request(false);
        req.funding = SelectedFunding::Supply { profile };
        let now = now_ts() as u64;
        let update = sign_at(&req, now - 300);
        let shares = Nat::from(OFFER + 100);
        let position = SharePosition {
            ledger: debt_ledger(),
            native: shares.clone(),
            shares: shares.clone(),
            lending_index: Some(Nat::from(liquidium_pipeline_core::ray_math::RAY)),
        };
        let before = db.position_checkpoint(key).unwrap();
        db.create_reserved_supply_submitting("expired", &req, &update, &position, &before)
            .await
            .unwrap();
        db.mark_ambiguous("expired", "timeout", None).await.unwrap();
        SqliteConnection::establish(file.path().to_str().unwrap())
            .unwrap()
            .batch_execute("UPDATE liquidation_intents SET created_at=created_at-360")
            .unwrap();
        let records = vec![now - 600, now - 310, now - 10]
            .into_iter()
            .enumerate()
            .map(|(index, timestamp)| {
                let id = Nat::from(index as u64);
                let event_type = if masked && index == 1 {
                    ProtocolEventType::LiquidationSharesCredited {
                        pool: debt_pool(),
                        liquidation_id: 9u8.into(),
                        supply_shares: 100u8.into(),
                        value_native: 100u8.into(),
                    }
                } else {
                    ProtocolEventType::EmergencyPauseUpdated(false)
                };
                (
                    id.clone(),
                    ProtocolEvent {
                        id,
                        user: profile,
                        timestamp,
                        event_type,
                    },
                )
            })
            .collect::<Vec<_>>();
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_read_ingress_status()
            .returning(|_, _| Ok(RequestStatusResponse::Unknown));
        let page = move |args: Vec<u8>| {
            let (start, limit): (Nat, u64) = candid::decode_args(&args).unwrap();
            Ok(records
                .iter()
                .filter(|(id, _)| id >= &start)
                .take(limit as usize)
                .cloned()
                .collect::<Vec<_>>())
        };
        let query = page.clone();
        agent
            .expect_call_query::<Vec<(Nat, ProtocolEvent)>>()
            .returning(move |_, _, args| query(args));
        agent
            .expect_call_update::<Vec<(Nat, ProtocolEvent)>>()
            .returning(move |_, _, args| page(args));
        agent
            .expect_call_update::<Option<LendingPositionView>>()
            .times(usize::from(!masked))
            .returning(move |_, _, _| {
                Ok(Some(LendingPositionView {
                    deposited_native_now: shares.clone(),
                    deposit_scaled: shares.clone(),
                    lending_index_now: None,
                }))
            });
        let recovery = IntentRecovery::new(
            Arc::new(agent),
            db.clone(),
            Arc::new(MockLedgerHistoryBackend::new()),
            lending(),
            update.sender,
        );
        let summary = recovery.resolve_ambiguous_supply().await.unwrap();
        assert_eq!(
            (summary.open, summary.failed),
            (usize::from(masked), usize::from(!masked))
        );
        let available = db.funding_position_snapshot(key, position).unwrap().shares;
        assert_eq!(available, Nat::from(if masked { 100 } else { OFFER + 100 }));
    }
}

#[tokio::test]
async fn lost_wallet_reply_settles_only_its_original_claim_once() {
    for accepted in [true, false] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let signer = Agent::builder()
            .with_url("http://127.0.0.1:4943")
            .with_identity(BasicIdentity::from_raw_key(&[7; 32]))
            .build()
            .unwrap();
        let owner = signer.get_principal().unwrap();
        let request = request(false);
        let update = signer
            .update(&lending(), "liquidate_with_slippage")
            .with_arg(candid::encode_args((&request.liquidation, &request.min_collateral_amount)).unwrap())
            .sign()
            .unwrap();
        use crate::liquidation::funding_policy::WalletFunds;
        let raw = Nat::from(OFFER + 10);
        let funds = WalletFunds::preview(&db, owner, debt_ledger(), raw.clone()).unwrap();
        db.admit_wallet("lost", &request, &update, &1u8.into(), &funds).unwrap();
        assert_eq!(
            WalletFunds::preview(&db, owner, debt_ledger(), raw.clone())
                .unwrap()
                .available(),
            9u8
        );
        db.mark_ambiguous("lost", "timeout", None).await.unwrap();
        let mut agent = MockPipelineAgent::new();
        agent.expect_timed_ingress_status().once().returning(move |_, id| {
            assert_eq!(update.request_id, *id);
            let status = if accepted {
                let response = Ok::<_, liquidium_pipeline_core::types::protocol_types::ProtocolError>(result(42, None));
                RequestStatusResponse::Replied(ReplyResponse {
                    arg: Encode!(&response).unwrap(),
                })
            } else {
                RequestStatusResponse::Rejected(RejectResponse {
                    reject_code: RejectCode::DestinationInvalid,
                    reject_message: String::new(),
                    error_code: None,
                })
            };
            Ok((status, Nat::from(update.ingress_expiry)))
        });
        let recovery = IntentRecovery::new(
            Arc::new(agent),
            db.clone(),
            Arc::new(MockLedgerHistoryBackend::new()),
            lending(),
            owner,
        );
        let summary = recovery.resolve_ambiguous().await.unwrap();
        assert_eq!(
            (summary.recovered, summary.failed),
            (usize::from(accepted), usize::from(!accepted))
        );
        assert_eq!(recovery.resolve_ambiguous().await.unwrap(), RecoverySummary::default());
        let current = if accepted { Nat::from(9u8) } else { raw };
        let free = WalletFunds::preview(&db, owner, debt_ledger(), current.clone())
            .unwrap()
            .available();
        assert_eq!(free, current);
        assert!(db.main_obligations(owner, debt_ledger()).unwrap().debits.is_empty());
    }
}

#[tokio::test]
async fn certified_supply_reply_recovers_pending_tokens_and_credited_shares_after_restart() {
    for (pays_shares, transfer, row_status) in [
        (false, TransferStatus::Pending, ResultStatus::WaitingCollateral),
        (true, TransferStatus::Success, ResultStatus::HeldAsShares),
    ] {
        let fixture = SupplyRecoveryFixture::interrupted(pays_shares).await;
        let result = fixture.accepted_reply(transfer);
        let summary = fixture.recover_status(replied(Ok(result.clone()))).await;
        assert_eq!(
            summary,
            RecoverySummary {
                recovered: 1,
                failed: 0,
                open: 0
            }
        );
        assert_eq!(fixture.status().await, LiquidationIntentStatus::Accepted);
        let row = fixture.store.get_result("42").await.unwrap().unwrap();
        assert_eq!(row.status, row_status);
        let receipt = decode_receipt_wrapper(&row).unwrap().unwrap().receipt;
        let recovered = receipt.liquidation_result.unwrap();
        assert_eq!(recovered.supply_funding.as_ref(), Some(&result.funding));
        assert_eq!(recovered.amounts.debt_repaid, result.liquidation.amounts.debt_repaid);
        assert_eq!(
            fixture.recover(MockPipelineAgent::new()).await,
            RecoverySummary::default()
        );
    }
}

#[tokio::test]
async fn typed_refusals_close_supply_intents_but_unproven_outcomes_keep_the_guard() {
    let fixture = SupplyRecoveryFixture::interrupted(false).await;
    let rejected = RequestStatusResponse::Rejected(RejectResponse {
        reject_code: RejectCode::CanisterError,
        reject_message: "callback trapped".into(),
        error_code: None,
    });
    for status in [
        RequestStatusResponse::Unknown,
        RequestStatusResponse::Received,
        RequestStatusResponse::Processing,
        RequestStatusResponse::Done,
        rejected,
        RequestStatusResponse::Replied(ReplyResponse { arg: vec![0] }),
    ] {
        assert_eq!(fixture.recover_status(status).await.open, 1);
        assert_eq!(fixture.status().await, LiquidationIntentStatus::Ambiguous);
    }
    let reopened = fixture.reopen();
    assert!(reopened.pending_supply_share_change(debt_pool()).unwrap());
    assert!(
        !reopened
            .pending_supply_share_change(fixture.request.liquidation.collateral_pool_id)
            .unwrap()
    );
    assert!(matches!(
        fixture.store.create_submitting("replacement", &request(false)).await,
        Err(error) if error.downcast_ref::<crate::persistance::LiquidationIntentConflict>().is_some()
    ));
    let summary = fixture
        .recover_status(replied(Err(ProtocolError::InsufficientFunds)))
        .await;
    assert_eq!(
        summary,
        RecoverySummary {
            recovered: 0,
            failed: 1,
            open: 0
        }
    );
    assert_eq!(fixture.status().await, LiquidationIntentStatus::Failed);
    assert!(!reopened.pending_supply_share_change(debt_pool()).unwrap());
    assert!(fixture.store.get_result("42").await.unwrap().is_none());
    fixture
        .store
        .create_submitting("replacement", &request(false))
        .await
        .unwrap();
}

#[tokio::test]
async fn recovered_share_payout_waits_for_supply_reservations_then_withdraws_once_across_restarts() {
    let fixture = SupplyRecoveryFixture::interrupted(true).await;
    let accepted = fixture.accepted_reply(TransferStatus::Success);
    assert_eq!(fixture.recover_status(replied(Ok(accepted.clone()))).await.recovered, 1);
    let collateral_pool = fixture.request.liquidation.collateral_pool_id;
    let seized = accepted.liquidation.amounts.share_payout_native();

    let mut competing = fixture.request.clone();
    std::mem::swap(
        &mut competing.liquidation.debt_pool_id,
        &mut competing.liquidation.collateral_pool_id,
    );
    std::mem::swap(&mut competing.debt_asset, &mut competing.collateral_asset);
    competing.liquidation.collateral_share_receiver = None;
    competing.swap_args = None;
    let update = signed_supply_request(&competing);
    fixture
        .store
        .create_supply_submitting("competing", &competing, &update)
        .await
        .unwrap();
    fixture
        .store
        .recover_submitting_as_ambiguous("process restarted")
        .await
        .unwrap();
    assert!(fixture.reopen().pending_supply_share_change(collateral_pool).unwrap());

    fixture.withdraw_tick(MockSharePositions::new()).await;
    let row = fixture.store.get_result("42").await.unwrap().unwrap();
    assert_eq!(row.status, ResultStatus::HeldAsShares);
    assert!(
        decode_receipt_wrapper(&row)
            .unwrap()
            .unwrap()
            .share_holding
            .unwrap()
            .open
            .is_none()
    );

    let mut agent = MockPipelineAgent::new();
    agent.expect_read_ingress_status().once().returning(move |_, id| {
        assert_eq!(*id, update.request_id);
        Ok(replied(Err(ProtocolError::InsufficientFunds)))
    });
    assert_eq!(fixture.recover(agent).await.failed, 1);
    assert!(!fixture.reopen().pending_supply_share_change(collateral_pool).unwrap());

    fixture
        .withdraw_tick(share_pool_mock(Nat::from(0u8), seized.clone()))
        .await;
    let mut row = fixture.store.get_result("42").await.unwrap().unwrap();
    let mut wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
    assert_eq!(row.status, ResultStatus::HeldAsShares);
    let holding = wrapper.share_holding.as_mut().unwrap();
    assert!(holding.open.is_none());
    holding.next_try_at = 0;
    encode_meta(&mut row, &wrapper).unwrap();
    fixture.store.upsert_result(row).await.unwrap();

    let mut positions = share_pool_mock(seized.clone(), seized.clone());
    positions.expect_newest_index().once().returning(|_, _| Ok(500));
    let expected_amount = seized.clone();
    let expected_profile = accepted.funding.funding_profile;
    positions
        .expect_withdraw()
        .once()
        .returning(move |profile, pool, amount, _, _| {
            assert_eq!(
                (profile, pool, &amount),
                (expected_profile, collateral_pool, &expected_amount)
            );
            Ok(WithdrawAccepted {
                accepted_at: None,
                outflow_id: "supply-withdrawal".into(),
                amount,
            })
        });
    fixture.withdraw_tick(positions).await;
    assert_eq!(
        fixture.store.get_result("42").await.unwrap().unwrap().status,
        ResultStatus::HeldAsShares
    );

    let mut positions = MockSharePositions::new();
    let received = seized.clone() - Nat::from(10_000u64);
    let payout = received.clone();
    positions.expect_arrived().once().returning(move |query| {
        assert_eq!(query.outflow_id, "supply-withdrawal");
        assert_eq!(query.after_index, 500);
        Ok(Some(payout.clone()))
    });
    fixture.withdraw_tick(positions).await;
    fixture.withdraw_tick(MockSharePositions::new()).await;

    let row = fixture.store.get_result("42").await.unwrap().unwrap();
    let wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
    assert_eq!(row.status, ResultStatus::Enqueued);
    let holding = wrapper.share_holding.unwrap();
    assert!(holding.open.is_none());
    assert_eq!(holding.arrived, received);
    let liquidation = wrapper.receipt.liquidation_result.unwrap();
    assert_eq!(liquidation.supply_funding.as_ref(), Some(&accepted.funding));
    assert_eq!(
        liquidation.amounts.debt_repaid,
        accepted.liquidation.amounts.debt_repaid
    );
    assert_eq!(liquidation.amounts.collateral_received, received);
    assert_eq!(liquidation.amounts.share_payout_native(), seized);
}

#[tokio::test]
async fn reply_with_a_mismatched_funding_profile_stays_unresolved() {
    let fixture = SupplyRecoveryFixture::interrupted(false).await;
    let mut result = fixture.accepted_reply(TransferStatus::Success);
    result.funding.funding_profile = liquidator();
    assert_eq!(fixture.recover_status(replied(Ok(result))).await.open, 1);
    assert_eq!(fixture.status().await, LiquidationIntentStatus::Ambiguous);
    assert!(fixture.store.get_result("42").await.unwrap().is_none());
}

#[tokio::test]
async fn recovery_holds_a_saved_ingress_with_a_mismatched_request_id() {
    let fixture = SupplyRecoveryFixture::interrupted(false).await;
    let mut update = fixture.update.clone();
    update.arg.push(0);
    let mut conn = SqliteConnection::establish(fixture.file.path().to_str().unwrap()).unwrap();
    diesel::sql_query("UPDATE liquidation_intents SET scope_json = json_set(scope_json, '$.supply_ingress', json(?)) WHERE intent_id = ?")
        .bind::<Text, _>(serde_json::to_string(&update).unwrap())
        .bind::<Text, _>(INTENT_ID)
        .execute(&mut conn)
        .unwrap();
    assert_eq!(fixture.recover(MockPipelineAgent::new()).await.open, 1);
    assert_eq!(fixture.status().await, LiquidationIntentStatus::Ambiguous);
    assert!(fixture.store.get_result("42").await.unwrap().is_none());
}

#[tokio::test]
async fn saved_acceptance_survives_queue_failure_and_the_recovery_age_limit() {
    let fixture = SupplyRecoveryFixture::interrupted(false).await;
    fixture.exec_sql(
        "CREATE TRIGGER reject_handoff BEFORE INSERT ON liquidation_results
         BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END;",
    );
    let reply = replied(Ok(fixture.accepted_reply(TransferStatus::Pending)));
    assert_eq!(fixture.recover_status(reply).await.open, 1);
    let saved = fixture.store.get_intent(INTENT_ID).await.unwrap().unwrap();
    assert_eq!(saved.status, LiquidationIntentStatus::Ambiguous);
    assert_eq!(saved.liquidation_id.as_deref(), Some("42"));
    assert!(saved.receipt_json.is_some());
    assert!(fixture.store.get_result("42").await.unwrap().is_none());
    fixture.exec_sql("DROP TRIGGER reject_handoff; UPDATE liquidation_intents SET created_at = 0;");
    assert_eq!(fixture.recover(MockPipelineAgent::new()).await.recovered, 1);
    assert_eq!(fixture.status().await, LiquidationIntentStatus::Accepted);
    assert_eq!(
        fixture.store.get_result("42").await.unwrap().unwrap().status,
        ResultStatus::WaitingCollateral
    );
}

#[tokio::test]
async fn old_supply_intent_without_a_saved_acceptance_stays_open_without_polling() {
    let fixture = SupplyRecoveryFixture::interrupted(false).await;
    fixture.exec_sql("UPDATE liquidation_intents SET created_at = 0;");

    assert_eq!(fixture.recover(MockPipelineAgent::new()).await.open, 1);
    assert_eq!(fixture.status().await, LiquidationIntentStatus::Ambiguous);
    assert!(fixture.store.get_result("42").await.unwrap().is_none());
}

#[tokio::test]
async fn wallet_absence_requires_both_lending_history_and_a_synced_ledger() {
    use crate::liquidation::funding_policy::WalletFunds;
    for (complete, synced, debit, stale) in [
        (true, true, false, false),
        (false, true, false, false),
        (true, false, false, false),
        (true, true, true, false),
        (true, true, false, true),
    ] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let signer = Agent::builder()
            .with_url("http://127.0.0.1:4943")
            .with_identity(BasicIdentity::from_raw_key(&[7; 32]))
            .build()
            .unwrap();
        let owner = signer.get_principal().unwrap();
        let now = now_ts() as u64;
        let request = request(false);
        let update = signer
            .update(&lending(), "liquidate_with_slippage")
            .expire_at(std::time::UNIX_EPOCH + std::time::Duration::from_secs(now - 500))
            .with_arg(candid::encode_args((&request.liquidation, &request.min_collateral_amount)).unwrap())
            .sign()
            .unwrap();
        let raw = Nat::from(OFFER + 10);
        let funds = WalletFunds::preview(&db, owner, debt_ledger(), raw.clone()).unwrap();
        db.admit_wallet("lost", &request, &update, &1u8.into(), &funds).unwrap();
        db.mark_ambiguous("lost", "timeout", None).await.unwrap();
        SqliteConnection::establish(file.path().to_str().unwrap())
            .unwrap()
            .batch_execute("UPDATE liquidation_intents SET created_at=created_at-800")
            .unwrap();

        let mut history = MockLedgerHistoryBackend::new();
        if complete && !stale {
            history
                .expect_verified_transfers_since()
                .once()
                .return_once(move |ledger, account, _| {
                    assert_eq!((ledger, account.owner), (debt_ledger(), owner));
                    if !synced {
                        return Err("index behind".into());
                    }
                    if !debit {
                        return Ok(vec![]);
                    }
                    let mut tx = offer_transfer(42, OFFER, 0);
                    tx.from = LedgerParty::Account(owner.into());
                    tx.memo = None;
                    Ok(vec![tx])
                });
        }
        let released = complete && synced && !debit && !stale;
        history
            .expect_recent_transfers()
            .times(usize::from(!released))
            .returning(|_, _, _| Ok(vec![]));
        let recovery = IntentRecovery::new(
            Arc::new(wallet_history(now, complete, if stale { now - 600 } else { now })),
            db.clone(),
            Arc::new(history),
            lending(),
            owner,
        );
        let summary = recovery.resolve_ambiguous().await.unwrap();
        assert_eq!(
            (summary.failed, summary.open),
            (usize::from(released), usize::from(!released))
        );
        let available = WalletFunds::preview(&db, owner, debt_ledger(), raw.clone())
            .unwrap()
            .available();
        assert_eq!(available, if released { raw } else { Nat::from(9u8) });
    }
}

#[tokio::test]
async fn a_panicking_supply_lookup_keeps_its_claim_and_allows_the_next_recovery() {
    let fixture = SupplyRecoveryFixture::interrupted(false).await;
    fixture.exec_sql(
        "CREATE TRIGGER reject_handoff BEFORE INSERT ON liquidation_results
         BEGIN SELECT RAISE(ABORT, 'queue unavailable'); END;",
    );
    let reply = replied(Ok(fixture.accepted_reply(TransferStatus::Pending)));
    assert_eq!(fixture.recover_status(reply).await.open, 1);
    fixture.exec_sql("DROP TRIGGER reject_handoff;");
    let mut other = fixture.request.clone();
    other.liquidation.borrower = Principal::from_slice(&[196]);
    other.liquidation.debt_pool_id = Principal::from_slice(&[197]);
    let signed = signed_supply_request(&other);
    fixture
        .store
        .create_supply_submitting("interrupted", &other, &signed)
        .await
        .unwrap();
    fixture.store.recover_submitting_as_ambiguous("restart").await.unwrap();
    fixture.exec_sql("UPDATE liquidation_intents SET created_at = created_at - 60 WHERE intent_id = 'interrupted'");
    let mut agent = MockPipelineAgent::new();
    agent.expect_read_ingress_status().once().returning(move |_, id| {
        assert_eq!(*id, signed.request_id);
        panic!("interrupted lookup");
    });
    let summary = fixture.recover(agent).await;
    assert_eq!(summary.open, 1);
    assert_eq!(summary.recovered, 1);
    assert_eq!(fixture.status().await, LiquidationIntentStatus::Accepted);
    assert_eq!(
        fixture
            .reopen()
            .get_intent("interrupted")
            .await
            .unwrap()
            .unwrap()
            .status,
        LiquidationIntentStatus::Ambiguous
    );
}

#[tokio::test(start_paused = true)]
async fn timeout_leaves_the_following_recovery_runnable() {
    use super::super::{Interruption, REQUEST_BUDGET, bounded};
    let mut results = Vec::new();
    for ready in [false, true] {
        let work = async {
            if !ready {
                std::future::pending::<()>().await;
            }
            42
        };
        results.push(bounded(REQUEST_BUDGET, work).await);
    }
    assert!(matches!(results.as_slice(), [Err(Interruption::Timeout), Ok(42)]));
}

#[tokio::test]
async fn expired_supply_selects_only_a_unique_unclaimed_offer_from_the_right_profile() {
    use liquidium_pipeline_core::types::lending_bindings::{ProtocolError, ProtocolEvent};
    for duplicate in [false, true] {
        let now = now_ts() as u64;
        let fixture = SupplyRecoveryFixture::interrupted_at(false, now - 300).await;
        let req = &fixture.request;
        let SelectedFunding::Supply { profile } = req.funding else {
            unreachable!()
        };
        let db = fixture.reopen();
        fixture.exec_sql("UPDATE liquidation_intents SET created_at=created_at-360");
        let mut previous = request(false);
        previous.liquidation.borrower = Principal::anonymous();
        db.create_submitting("prior", &previous).await.unwrap();
        let prior = crate::stages::executor::ExecutionReceipt::from_result(previous, result(41, None));
        db.mark_accepted("prior", "41", &prior).await.unwrap();
        let mut competitor = req.clone();
        competitor.liquidation.receiver_address = Principal::anonymous();
        let mut records = vec![
            executed_event(0, now - 600, req, profile, 39),
            executed_event(1, now - 340, &competitor, profile, 40),
            executed_event(2, now - 330, req, profile, 41),
            executed_event(3, now - 320, req, profile, LIQUIDATION_ID),
            executed_event(4, now - 310, req, Principal::anonymous(), 43),
            executed_event(5, now - 10, req, profile, 44),
        ];
        if duplicate {
            records[4] = executed_event(4, now - 310, req, profile, 43);
        }
        let page = move |args: Vec<u8>| {
            let (start, limit): (Nat, u64) = candid::decode_args(&args).unwrap();
            Ok(records
                .iter()
                .filter(|event| event.id >= start)
                .take(limit as usize)
                .map(|event| (event.id.clone(), event.clone()))
                .collect::<Vec<_>>())
        };
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_read_ingress_status()
            .returning(|_, _| Ok(RequestStatusResponse::Unknown));
        let query = page.clone();
        agent
            .expect_call_query::<Vec<(Nat, ProtocolEvent)>>()
            .returning(move |_, _, args| query(args));
        agent
            .expect_call_update::<Vec<(Nat, ProtocolEvent)>>()
            .returning(move |_, _, args| page(args));
        let reply = fixture.accepted_reply(TransferStatus::Success);
        agent
            .expect_call_update::<Result<SupplyFundedLiquidationResult, ProtocolError>>()
            .times(usize::from(!duplicate))
            .returning(move |_, method, arg| {
                assert_eq!(method, "get_supply_funded_liquidation");
                assert_eq!(candid::decode_one::<u128>(&arg).unwrap(), LIQUIDATION_ID);
                Ok(Ok(reply.clone()))
            });
        let recovery = IntentRecovery::new(
            Arc::new(agent),
            db,
            Arc::new(MockLedgerHistoryBackend::new()),
            lending(),
            fixture.update.sender,
        );
        let summary = recovery.resolve_ambiguous_supply().await.unwrap();
        assert_eq!(
            (summary.recovered, summary.open),
            (usize::from(!duplicate), usize::from(duplicate))
        );
        assert_eq!(
            fixture.status().await,
            if duplicate {
                LiquidationIntentStatus::Ambiguous
            } else {
                LiquidationIntentStatus::Accepted
            }
        );
    }
}
