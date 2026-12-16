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
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let mut request = request(false);
        let profile = Principal::self_authenticating(b"supply funding profile");
        request.funding = SelectedFunding::Supply { profile };
        request.liquidation.collateral_share_receiver = pays_shares.then_some(profile);
        request.min_collateral_amount = Nat::from(1u8);
        let update = signed_supply_request(&request);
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
            expiry_timestamp: now_ts() as u64 + 120,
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

fn replied(result: Result<SupplyFundedLiquidationResult, ProtocolError>) -> RequestStatusResponse {
    RequestStatusResponse::Replied(ReplyResponse {
        arg: Encode!(&result).unwrap(),
    })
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
    assert!(reopened.liquidation_supply_busy(debt_pool(), false).unwrap());
    assert!(reopened.liquidation_supply_busy(debt_pool(), true).unwrap());
    assert!(
        !reopened
            .liquidation_supply_busy(fixture.request.liquidation.collateral_pool_id, false)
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
    assert!(!reopened.liquidation_supply_busy(debt_pool(), false).unwrap());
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
    diesel::sql_query("UPDATE liquidation_supply_ingress SET signed_update_json = ? WHERE intent_id = ?")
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
