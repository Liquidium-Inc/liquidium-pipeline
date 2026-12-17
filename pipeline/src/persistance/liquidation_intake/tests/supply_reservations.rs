use std::{
    sync::{Arc, Barrier},
    thread,
};

use candid::{Encode, Nat, Principal};
use diesel::connection::SimpleConnection;
use ic_agent::{
    Agent,
    agent::{ReplyResponse, RequestStatusResponse, signed::SignedUpdate},
    identity::BasicIdentity,
};
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::MockLedgerHistoryBackend, lending::sign_supply_liquidation,
    pipeline_agent::MockPipelineAgent,
};
use liquidium_pipeline_core::{
    ray_math::RAY,
    types::{
        lending_bindings::ProtocolError,
        protocol_types::{
            IcpCallerAuth, LendingSignature, LiquidateFromSupplyRequest, LiquidationSupplyFunding,
            SignedLiquidateFromSupplyRequest, SupplyFundedLiquidationResult, TransferStatus,
        },
    },
};
use tempfile::NamedTempFile;

use crate::{
    liquidation::{
        funding_policy::SelectedFunding,
        intent_recovery::IntentRecovery,
        share_position_adapter::SharePosition,
        supply_reservations::{SupplyPositionKey, SupplyReservationError},
    },
    persistance::{WalStore, supply_reservations::SupplyJournalBlock},
};

use super::{
    ExecutionReceipt, ExecutorRequest, LiquidationIntentConflict, LiquidationIntentStatus, LiquidationIntentStore,
    ResultStatus, SqliteWalStore, tests,
};

fn principal(seed: u8) -> Principal {
    Principal::self_authenticating([seed])
}

fn position_key(profile: u8, pool: u8) -> SupplyPositionKey {
    SupplyPositionKey {
        profile: principal(profile),
        pool: principal(pool),
    }
}

fn observation(shares: impl Into<Nat>) -> SharePosition {
    let shares = shares.into();
    SharePosition {
        ledger: principal(3),
        native: shares.clone(),
        shares,
        lending_index: Some(Nat::from(RAY)),
    }
}

fn supply_request(key: SupplyPositionKey, borrower: u8, amount: impl Into<Nat>) -> ExecutorRequest {
    let mut request = tests::request();
    request.funding = SelectedFunding::Supply { profile: key.profile };
    request.liquidation.borrower = principal(borrower);
    request.liquidation.debt_pool_id = key.pool;
    request.liquidation.debt_amount = amount.into();
    request
}

fn signed_update(request: &ExecutorRequest) -> SignedUpdate {
    let SelectedFunding::Supply { profile } = request.funding else {
        panic!("expected a supply-funded request");
    };
    let agent = Agent::builder()
        .with_url("http://127.0.0.1:4943")
        .with_identity(BasicIdentity::from_raw_key(&[7; 32]))
        .build()
        .unwrap();
    sign_supply_liquidation(
        &agent,
        principal(9),
        &SignedLiquidateFromSupplyRequest {
            data: LiquidateFromSupplyRequest {
                funding_profile: profile,
                liquidation: request.liquidation.clone(),
                min_collateral_amount: request.min_collateral_amount.clone(),
                expiry_timestamp: crate::utils::now_ts() as u64 + 120,
            },
            signature_info: LendingSignature::IcpCaller(IcpCallerAuth {
                principal: agent.get_principal().unwrap(),
                subaccount: None,
            }),
        },
    )
    .unwrap()
}

fn accepted(request: &ExecutorRequest, repaid: u8, burned: u8, transfer: TransferStatus) -> ExecutionReceipt {
    let SelectedFunding::Supply { profile } = request.funding else {
        panic!("expected a supply-funded request");
    };
    let mut liquidation = tests::receipt(42).liquidation_result.unwrap();
    liquidation.amounts.debt_repaid = repaid.into();
    liquidation.supply_funding = Some(LiquidationSupplyFunding {
        funding_profile: profile,
        burned_supply_shares: burned.into(),
    });
    liquidation.collateral_tx.status = transfer;
    ExecutionReceipt::from_result(request.clone(), liquidation)
}

struct Journal {
    file: NamedTempFile,
    store: SqliteWalStore,
    key: SupplyPositionKey,
}

impl Journal {
    fn new() -> Self {
        let file = NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
        Self {
            file,
            store,
            key: position_key(1, 2),
        }
    }

    fn seeded() -> Self {
        let journal = Self::new();
        journal
            .store
            .initialize_supply_ceiling(journal.key, &100u8.into())
            .unwrap();
        journal
    }

    fn reopen(&self) -> SqliteWalStore {
        SqliteWalStore::new(self.file.path().to_str().unwrap()).unwrap()
    }

    fn claim(&self, id: &str, request: &ExecutorRequest, observed: u8) -> anyhow::Result<()> {
        self.store.create_supply_submitting_with_reservation(
            id,
            request,
            &signed_update(request),
            &observation(observed),
        )
    }

    fn offer(&self, id: &str, borrower: u8, amount: u8) -> anyhow::Result<()> {
        self.claim(id, &supply_request(self.key, borrower, amount), 100)
    }
}

#[test]
fn concurrent_connections_admit_only_claims_that_fit() {
    for (offers, expected_accepted) in [([50u8, 50], 2), ([60, 60], 1)] {
        let journal = Journal::seeded();
        let other_store = journal.reopen();
        let barrier = Barrier::new(2);
        let results = thread::scope(|scope| {
            let workers = [&journal.store, &other_store]
                .into_iter()
                .zip(offers)
                .enumerate()
                .map(|(index, (store, offer))| {
                    let barrier = &barrier;
                    let request = supply_request(journal.key, 4 + index as u8, offer);
                    let update = signed_update(&request);
                    scope.spawn(move || {
                        barrier.wait();
                        store.create_supply_submitting_with_reservation(
                            &format!("intent-{index}"),
                            &request,
                            &update,
                            &observation(100u8),
                        )
                    })
                })
                .collect::<Vec<_>>();
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect::<Vec<_>>()
        });

        assert_eq!(
            results.iter().filter(|result| result.is_ok()).count(),
            expected_accepted
        );
        for error in results.into_iter().filter_map(Result::err) {
            assert_eq!(
                error.downcast_ref::<SupplyReservationError>(),
                Some(&SupplyReservationError::InsufficientShares {
                    required: 60u8.into(),
                    available: 40u8.into()
                })
            );
        }
    }
}

#[tokio::test]
async fn pool_and_profile_are_independent_but_the_same_borrower_and_debt_pool_conflict() {
    let journal = Journal::seeded();
    let other_pool = position_key(1, 7);
    let other_profile = position_key(8, 2);
    for key in [other_pool, other_profile] {
        journal.store.initialize_supply_ceiling(key, &100u8.into()).unwrap();
    }
    journal.offer("full", 4, 100).unwrap();
    journal
        .claim("other-pool", &supply_request(other_pool, 4, 100u8), 100)
        .unwrap();
    journal
        .claim("other-profile", &supply_request(other_profile, 5, 100u8), 100)
        .unwrap();

    let mut wallet = supply_request(journal.key, 4, 10u8);
    wallet.funding = SelectedFunding::Wallet;
    let error = journal.store.create_submitting("wallet", &wallet).await.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<LiquidationIntentConflict>(), Some(LiquidationIntentConflict::Position { intent_id }) if intent_id == "full")
    );

    wallet.liquidation.borrower = principal(6);
    let error = journal
        .store
        .create_submitting("other-wallet", &wallet)
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(SupplyJournalBlock::WalletProceedsReserved { .. })
    ));
    for id in ["full", "other-pool", "other-profile"] {
        journal
            .store
            .mark_failed(id, None, None, "Lending refused")
            .await
            .unwrap();
    }
    journal.store.create_submitting("other-wallet", &wallet).await.unwrap();
    let error = journal.offer("supply-replacement", 6, 10).unwrap_err();
    assert!(
        matches!(error.downcast_ref::<LiquidationIntentConflict>(), Some(LiquidationIntentConflict::Position { intent_id }) if intent_id == "other-wallet")
    );
}

#[tokio::test]
async fn ingress_constraint_failure_rolls_back_both_intent_and_claim() {
    let journal = Journal::seeded();
    journal.store.get_conn().unwrap().batch_execute(
        "CREATE TRIGGER refuse_ingress BEFORE INSERT ON liquidation_supply_ingress BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
    ).unwrap();
    assert!(journal.offer("fails", 4, 100).is_err());
    assert!(journal.store.get_intent("fails").await.unwrap().is_none());
    assert!(journal.store.get_supply_ingress("fails").await.unwrap().is_none());
    journal
        .store
        .get_conn()
        .unwrap()
        .batch_execute("DROP TRIGGER refuse_ingress")
        .unwrap();
    journal.offer("replacement", 5, 100).unwrap();
}

#[tokio::test]
async fn keeps_legacy_intents_conservative_after_migration_and_restart() {
    let journal = Journal::new();
    let other_pool = position_key(1, 7);
    let request = supply_request(journal.key, 4, 50u8);
    journal
        .store
        .create_supply_submitting("legacy", &request, &signed_update(&request))
        .await
        .unwrap();
    journal
        .store
        .get_conn()
        .unwrap()
        .batch_execute("DROP TABLE liquidation_supply_reservations; DROP TABLE liquidation_supply_positions;")
        .unwrap();

    let store = journal.reopen();
    store.recover_submitting_as_ambiguous("restarted").await.unwrap();
    store.initialize_supply_ceiling(other_pool, &100u8.into()).unwrap();
    let other = supply_request(other_pool, 5, 50u8);
    let create =
        || store.create_supply_submitting_with_reservation("next", &other, &signed_update(&other), &observation(100u8));
    let error = create().unwrap_err();
    assert!(
        matches!(error.downcast_ref::<LiquidationIntentConflict>(), Some(LiquidationIntentConflict::FundingProfile { intent_id, .. }) if intent_id == "legacy")
    );

    store
        .mark_failed("legacy", None, None, "confirmed Lending refusal")
        .await
        .unwrap();
    create().unwrap();
}

#[tokio::test]
async fn timeout_preserves_the_claim_and_original_ingress_until_refusal() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 60u8);
    let update = signed_update(&request);
    journal
        .store
        .create_supply_submitting_with_reservation("timeout", &request, &update, &observation(100u8))
        .unwrap();
    let store = journal.reopen();
    store
        .recover_submitting_as_ambiguous("restarted during ingress")
        .await
        .unwrap();
    let saved = store.get_supply_ingress("timeout").await.unwrap().unwrap();
    assert_eq!(saved.request_id, update.request_id);
    assert_eq!(saved.signed_update, update.signed_update);
    assert_eq!(
        store.get_intent("timeout").await.unwrap().unwrap().status,
        LiquidationIntentStatus::Ambiguous
    );

    let error = journal.offer("too-much", 5, 41).unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyReservationError>(),
        Some(&SupplyReservationError::InsufficientShares {
            required: 41u8.into(),
            available: 40u8.into(),
        })
    );
    journal.offer("fits", 5, 40).unwrap();
    let response: Result<SupplyFundedLiquidationResult, ProtocolError> = Err(ProtocolError::InsufficientFunds);
    let arg = Encode!(&response).unwrap();
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_read_ingress_status()
        .withf(move |canister, request_id| canister == &update.canister_id && *request_id == update.request_id)
        .once()
        .return_once(move |_, _| Ok(RequestStatusResponse::Replied(ReplyResponse { arg })));
    let recovery = IntentRecovery::new(
        Arc::new(agent),
        Arc::new(store),
        Arc::new(MockLedgerHistoryBackend::new()),
        saved.canister_id,
        saved.sender,
    );
    assert_eq!(recovery.resolve_ambiguous_supply().await.unwrap().failed, 1);
    journal.offer("released", 6, 60).unwrap();
}

#[tokio::test]
async fn partial_burn_is_applied_once_even_when_collateral_is_pending() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 60u8);
    journal.claim("accepted", &request, 100).unwrap();
    journal.offer("still-open", 5, 30).unwrap();
    let receipt = accepted(&request, 30, 30, TransferStatus::Pending);
    journal.store.mark_accepted("accepted", "42", &receipt).await.unwrap();
    assert!(journal.store.mark_accepted("accepted", "42", &receipt).await.is_err());
    assert_eq!(
        journal.store.get_result("42").await.unwrap().unwrap().status,
        ResultStatus::WaitingCollateral
    );

    let error = journal.offer("too-much", 6, 41).unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyReservationError>(),
        Some(&SupplyReservationError::InsufficientShares {
            required: 41u8.into(),
            available: 40u8.into(),
        })
    );
    journal.offer("unused", 6, 40).unwrap();
}

#[tokio::test]
async fn failed_handoff_rolls_back_the_burn_and_preserves_a_recovered_acceptance() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 60u8);
    journal.claim("accepted", &request, 100).unwrap();
    journal.store.get_conn().unwrap().batch_execute(
        "CREATE TRIGGER refuse_execution BEFORE INSERT ON liquidation_results BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
    ).unwrap();
    let receipt = accepted(&request, 40, 40, TransferStatus::Success);
    assert!(journal.store.mark_accepted("accepted", "42", &receipt).await.is_err());
    journal
        .store
        .mark_ambiguous("accepted", "queue insert failed", Some(receipt.clone()))
        .await
        .unwrap();
    assert!(
        journal
            .store
            .mark_failed("accepted", None, None, "contradictory refusal")
            .await
            .is_err()
    );
    journal.offer("fits-if-rolled-back", 5, 40).unwrap();

    let store = journal.reopen();
    store
        .get_conn()
        .unwrap()
        .batch_execute("DROP TRIGGER refuse_execution")
        .unwrap();
    store.mark_accepted("accepted", "42", &receipt).await.unwrap();
    journal.offer("remaining", 6, 20).unwrap();
}

#[tokio::test]
async fn burn_above_the_claim_is_recorded_and_fences_only_its_position() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 60u8);
    journal.claim("accepted", &request, 100).unwrap();
    let receipt = accepted(&request, 60, 61, TransferStatus::Failed("payout failed".to_owned()));
    journal.store.mark_accepted("accepted", "42", &receipt).await.unwrap();
    assert_eq!(
        journal.store.get_result("42").await.unwrap().unwrap().status,
        ResultStatus::WaitingCollateral
    );
    let error = journal.offer("follow-up", 5, 1).unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(&SupplyJournalBlock::UnreconciledDebit { position: journal.key })
    );

    let other = position_key(1, 7);
    journal.store.initialize_supply_ceiling(other, &100u8.into()).unwrap();
    journal.claim("other", &supply_request(other, 5, 100u8), 100).unwrap();
}

#[tokio::test]
async fn pending_and_unattributed_share_credits_do_not_create_capacity() {
    let journal = Journal::seeded();
    let mut wallet = tests::request();
    wallet.liquidation.collateral_pool_id = journal.key.pool;
    wallet.liquidation.collateral_share_receiver = Some(journal.key.profile);
    journal.store.create_submitting("credit", &wallet).await.unwrap();
    let debit = supply_request(journal.key, 4, 110u8);
    let error = journal.claim("blocked", &debit, 200).unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(&SupplyJournalBlock::PendingShareChange {
            position: journal.key,
            intent_id: "credit".into(),
        })
    );

    let mut credit = tests::receipt(42).liquidation_result.unwrap();
    credit.collateral_share_receiver = Some(journal.key.profile);
    credit.amounts.collateral_received = 0u8.into();
    credit.amounts.collateral_received_as_shares_native = Some(100u8.into());
    let receipt = ExecutionReceipt::from_result(wallet, credit);
    journal.store.mark_accepted("credit", "42", &receipt).await.unwrap();
    let error = journal.claim("still-blocked", &debit, 200).unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(&SupplyJournalBlock::UnattributedCollateral { position: journal.key })
    );
}

#[tokio::test]
async fn unreadable_holding_does_not_block_an_unrelated_pool() {
    let journal = Journal::seeded();
    let other_pool = position_key(1, 7).pool;
    let mut wallet = tests::request();
    wallet.liquidation.collateral_pool_id = other_pool;
    wallet.liquidation.collateral_share_receiver = Some(journal.key.profile);
    journal.store.create_submitting("credit", &wallet).await.unwrap();
    let mut credit = tests::receipt(42).liquidation_result.unwrap();
    credit.collateral_share_receiver = Some(journal.key.profile);
    credit.amounts.collateral_received = 0u8.into();
    credit.amounts.collateral_received_as_shares_native = Some(100u8.into());
    let receipt = ExecutionReceipt::from_result(wallet, credit);
    journal.store.mark_accepted("credit", "42", &receipt).await.unwrap();
    journal
        .store
        .get_conn()
        .unwrap()
        .batch_execute("UPDATE liquidation_results SET meta_json = '{ unreadable' WHERE liq_id = '42'")
        .unwrap();

    assert!(journal.store.liquidation_supply_busy(other_pool, false).unwrap());
    assert!(!journal.store.liquidation_supply_busy(journal.key.pool, false).unwrap());
    let debit = supply_request(journal.key, 4, 50u8);
    journal.claim("unrelated", &debit, 200).unwrap();
}

#[tokio::test]
async fn requires_a_reconciled_ceiling_and_preserves_large_claims_as_integers() {
    let journal = Journal::new();
    let request = supply_request(journal.key, 4, 1u8);
    let error = journal.claim("too-early", &request, 100).unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(&SupplyJournalBlock::Uninitialized { position: journal.key })
    );

    let large: Nat = Nat::from(u128::MAX) + 1u8;
    journal.store.initialize_supply_ceiling(journal.key, &large).unwrap();
    journal
        .store
        .initialize_supply_ceiling(journal.key, &(large.clone() + 1u8))
        .unwrap();
    let larger = supply_request(journal.key, 5, large.clone());
    journal
        .store
        .create_supply_submitting_with_reservation(
            "large",
            &larger,
            &signed_update(&larger),
            &observation(large.clone() + 1u8),
        )
        .unwrap();
    let error = journal
        .store
        .create_supply_submitting_with_reservation(
            "extra",
            &request,
            &signed_update(&request),
            &observation(large + 1u8),
        )
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyReservationError>(),
        Some(&SupplyReservationError::InsufficientShares {
            required: 1u8.into(),
            available: 0u8.into(),
        })
    );
}

#[tokio::test]
async fn rejects_an_ingress_signed_for_a_different_amount() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 25u8);
    let update = signed_update(&supply_request(journal.key, 4, 75u8));
    let error = journal
        .store
        .create_supply_submitting_with_reservation("mismatch", &request, &update, &observation(100u8))
        .unwrap_err();
    assert_eq!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(&SupplyJournalBlock::IngressMismatch)
    );
    assert!(journal.store.get_intent("mismatch").await.unwrap().is_none());
}

#[tokio::test]
async fn stale_submitting_ingress_is_visible_without_restarting() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 10u8);
    journal.claim("stale", &request, 200).unwrap();
    assert!(journal.store.list_ambiguous_supply().await.unwrap().is_empty());

    journal
        .store
        .get_conn()
        .unwrap()
        .batch_execute("UPDATE liquidation_intents SET updated_at = 0 WHERE intent_id = 'stale'")
        .unwrap();
    let entries = journal.store.list_ambiguous_supply().await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].intent_id, "stale");
    assert_eq!(entries[0].status, LiquidationIntentStatus::Submitting);
}

#[tokio::test]
async fn unsettled_supply_proceeds_hold_wallet_funding_and_approvals_before_refill() {
    use crate::liquidation::share_position_adapter::ledger_of;
    use crate::persistance::main_wallet::{MainWalletHold, MainWithdrawal};

    let journal = Journal::seeded();
    let mut supply = supply_request(journal.key, 4, 10u8);
    supply.swap_args = None;
    supply.collateral_asset = supply.debt_asset.clone();
    let ledger = ledger_of(&supply.debt_asset).unwrap();
    let withdrawal = MainWithdrawal {
        id: "operator".into(),
        owner: supply.liquidation.receiver_address,
        ledger,
        lending: principal(8),
        network: "https://icp0.io".into(),
        created_at: 1,
        prepared: None,
    };
    journal.store.begin_main_withdrawal(&withdrawal).unwrap();
    journal.claim("incoming", &supply, 200).unwrap();
    assert!(journal.store.wallet_funding_is_held(ledger).unwrap());
    assert!(!journal.store.main_approval_allowed(ledger).await.unwrap());
    assert!(journal.store.main_approval_allowed(principal(77)).await.unwrap());
    journal.store.finish_main_withdrawal(&withdrawal.id).unwrap();

    let error = journal.store.begin_main_withdrawal(&withdrawal).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<MainWalletHold>(),
        Some(MainWalletHold::UnsettledProceeds(_))
    ));
    let wallet = tests::request();
    let error = journal.store.create_submitting("wallet", &wallet).await.unwrap_err();
    assert!(matches!(
        error.downcast_ref::<SupplyJournalBlock>(),
        Some(SupplyJournalBlock::WalletProceedsReserved { .. })
    ));

    let receipt = accepted(&supply, 10, 10, TransferStatus::Success);
    journal.store.mark_accepted("incoming", "42", &receipt).await.unwrap();
    assert!(!journal.store.main_approval_allowed(ledger).await.unwrap());
    for (status, released) in [
        (ResultStatus::OperatorRequired, false),
        (ResultStatus::FailedPermanent, true),
        (ResultStatus::Succeeded, true),
    ] {
        journal
            .store
            .get_conn()
            .unwrap()
            .batch_execute(&format!(
                "UPDATE liquidation_results SET status = {} WHERE liq_id = '42'",
                status as i32
            ))
            .unwrap();
        assert_eq!(journal.store.main_approval_allowed(ledger).await.unwrap(), released);
    }
}

#[test]
fn read_only_quotes_use_chain_shares_only_when_the_reservation_schema_is_absent() {
    let journal = Journal::new();
    let mut conn = journal.store.get_conn().unwrap();
    let reader = SqliteWalStore::new_read_only_with_busy_timeout(journal.file.path().to_str().unwrap(), 500).unwrap();
    let quote = || reader.funding_position_snapshot(journal.key, observation(37u8));
    conn.batch_execute("DROP TABLE liquidation_supply_positions").unwrap();
    assert!(quote().is_err());
    conn.batch_execute("DROP TABLE liquidation_supply_reservations; DROP TABLE liquidation_supply_ingress")
        .unwrap();
    assert_eq!(quote().unwrap().shares, Nat::from(37u8));
    assert!(
        journal
            .store
            .funding_position_snapshot(journal.key, observation(37u8))
            .is_err()
    );
}

#[tokio::test]
async fn operator_absence_cannot_release_an_intent_with_a_saved_acceptance() {
    let journal = Journal::seeded();
    let request = supply_request(journal.key, 4, 10u8);
    journal.claim("recorded", &request, 200).unwrap();
    journal
        .store
        .get_conn()
        .unwrap()
        .batch_execute("UPDATE liquidation_intents SET updated_at = 0")
        .unwrap();
    assert!(journal.store.record_wallet_absence("recorded", "events", "blocks").is_err());
    journal
        .store
        .mark_ambiguous(
            "recorded",
            "execution row unavailable",
            Some(accepted(&request, 10, 10, TransferStatus::Success)),
        )
        .await
        .unwrap();
    assert!(
        journal
            .store
            .record_supply_intent_absent("recorded", "operator evidence")
            .await
            .is_err()
    );
    let saved = journal.store.get_intent("recorded").await.unwrap().unwrap();
    assert_eq!(saved.status, LiquidationIntentStatus::Ambiguous);
    assert_eq!(saved.liquidation_id.as_deref(), Some("42"));
}
