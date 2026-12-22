use super::super::WithdrawalAttempt;
use super::*;
use crate::liquidation::{
    share_position_adapter::{WithdrawAccepted, WithdrawFailure},
    supply_reservations::SupplyPositionKey,
};
use crate::{
    persistance::{OpenWithdraw, WalStore, WithdrawalNetwork},
    stages::share_withdraw_watcher::held_record,
    wal::{decode_receipt_wrapper, encode_meta},
};
use ic_agent::{
    RequestId,
    agent::{RejectCode, RejectResponse, ReplyResponse, RequestStatusResponse},
};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
use liquidium_pipeline_core::{
    tokens::chain_token::ChainToken,
    types::{
        lending_bindings::{AccountType, OutflowDetails, OutflowType, ProtocolEvent, ProtocolEventType},
        protocol_types::{LendingOutflow, LendingPositionView, ProtocolError},
    },
};

fn key() -> SupplyPositionKey {
    SupplyPositionKey {
        profile: Principal::from_slice(&[1]),
        pool: pool(),
    }
}

fn destination() -> Principal {
    Principal::from_slice(&[2])
}

fn event(id: u8, timestamp: u64, event_type: ProtocolEventType) -> ProtocolEvent {
    ProtocolEvent {
        id: id.into(),
        timestamp,
        user: key().profile,
        event_type,
    }
}

fn outflow(index: u8, timestamp: u64, id: &str, amount: u8) -> ProtocolEvent {
    event(
        index,
        timestamp,
        ProtocolEventType::WithdrawalConfirmed {
            pool: pool(),
            details: OutflowDetails {
                id: id.into(),
                txid: None,
                outflow_type: OutflowType::Withdraw,
                outflow_ref: None,
                amount: amount.into(),
                receiver: AccountType::Native(destination()),
            },
        },
    )
}

fn overlapping_attempts() -> (tempfile::NamedTempFile, SqliteWalStore) {
    use diesel::{Connection, RunQueryDsl, SqliteConnection, sql_types::Text};
    let (file, wal) = journal();
    let earlier = RequestId::new(&[2; 32]);
    for id in [earlier, RequestId::new(&[1; 32])] {
        wal.track_withdrawal(id, key().profile, pool(), destination(), 1000)
            .unwrap();
    }
    let mut conn = SqliteConnection::establish(file.path().to_str().unwrap()).unwrap();
    diesel::sql_query("UPDATE withdrawal_attempts SET outflow_id = '801', accepted_at = 900 WHERE request_id = ?")
        .bind::<Text, _>(earlier.to_string())
        .execute(&mut conn)
        .unwrap();
    (file, wal)
}

fn quiet_history() -> Vec<ProtocolEvent> {
    vec![event(0, 500, ProtocolEventType::EmergencyPauseUpdated(false))]
}

fn credit() -> ProtocolEvent {
    event(
        1,
        960,
        ProtocolEventType::LiquidationSharesCredited {
            pool: pool(),
            liquidation_id: 8u8.into(),
            supply_shares: 30u8.into(),
            value_native: 30u8.into(),
        },
    )
}

fn agent_with_status(status: RequestStatusResponse) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent.expect_read_ingress_status().once().return_once(move |_, id| {
        assert_eq!(*id, RequestId::new(&[1; 32]));
        Ok(status)
    });
    agent
}

fn agent_with_history(events: Vec<ProtocolEvent>) -> MockPipelineAgent {
    let mut agent = agent_with_status(RequestStatusResponse::Unknown);
    let page = move |args: Vec<u8>| {
        let (start, limit): (Nat, u64) = candid::decode_args(&args).unwrap();
        Ok(events
            .iter()
            .filter(|e| e.id >= start)
            .take(limit as usize)
            .map(|e| (e.id.clone(), e.clone()))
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
}

fn position(shares: u8) -> LendingPositionView {
    LendingPositionView {
        deposited_native_now: shares.into(),
        deposit_scaled: shares.into(),
        lending_index_now: None,
    }
}

async fn recover(
    wal: &SqliteWalStore,
    agent: MockPipelineAgent,
    expiry: u64,
) -> Option<Result<WithdrawAccepted, WithdrawFailure>> {
    recover_with_baseline(wal, agent, expiry, Some(&100u8.into())).await
}

async fn recover_with_baseline(
    wal: &SqliteWalStore,
    agent: MockPipelineAgent,
    expiry: u64,
    shares_before: Option<&Nat>,
) -> Option<Result<WithdrawAccepted, WithdrawFailure>> {
    let token = ChainToken::Icp {
        ledger: Principal::from_slice(&[5]),
        symbol: "ICP".into(),
        decimals: 8,
        fee: 1u8.into(),
    };
    WithdrawalAttempt {
        id: &RequestId::new(&[1; 32]),
        key: key(),
        destination: destination(),
        amount: &30u8.into(),
        shares_before,
        token: Some(&token),
        expiry: Some(expiry),
    }
    .recover(&agent, Principal::from_slice(&[3]), wal)
    .await
    .unwrap()
}

async fn pending_pair(other_amount: u8, other_expiry: u64) -> (tempfile::NamedTempFile, SqliteWalStore) {
    let (file, wal) = journal();
    for (number, amount, expiry) in [(1, 30, 1000), (2, other_amount, other_expiry)] {
        let id = RequestId::new(&[number; 32]);
        let mut row = held_record(&number.to_string(), amount.into(), 1, true);
        let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
        let holding = meta.share_holding.as_mut().unwrap();
        holding.profile = key().profile;
        holding.pool = pool();
        holding.withdrawal_ingress = Some(id);
        holding.open = Some(OpenWithdraw::Submitting {
            amount: amount.into(),
            shares_before: 200u8.into(),
            expiry_timestamp: Some(expiry),
            at: expiry as i64 - 60,
        });
        encode_meta(&mut row, &meta).unwrap();
        wal.upsert_result(row).await.unwrap();
        wal.track_withdrawal(id, key().profile, pool(), destination(), expiry)
            .unwrap();
    }
    (file, wal)
}

fn group_history(events: Vec<ProtocolEvent>) -> MockPipelineAgent {
    let mut agent = agent_with_history(events);
    agent
        .expect_read_ingress_status()
        .withf(|_, id| *id == RequestId::new(&[2; 32]))
        .returning(|_, _| Ok(RequestStatusResponse::Unknown));
    agent
}

fn attempt<'a>(id: &'a RequestId, amount: &'a Nat, expiry: u64) -> WithdrawalAttempt<'a> {
    WithdrawalAttempt {
        id,
        key: key(),
        destination: destination(),
        amount,
        shares_before: None,
        token: None,
        expiry: Some(expiry),
    }
}

async fn finish_slice(wal: &SqliteWalStore, row_id: &str, accepted: WithdrawAccepted) {
    let row = wal.get_result(row_id).await.unwrap().unwrap();
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    let holding = meta.share_holding.as_mut().unwrap();
    holding
        .record_withdrawal(&accepted, &token(), destination(), 2000)
        .unwrap();
    holding.open = None;
    let mut next = row.clone();
    encode_meta(&mut next, &meta).unwrap();
    wal.save_holding(&row, &next, None).await.unwrap();
}

#[tokio::test]
async fn overlapping_debits_bind_distinct_events_once_across_restart() {
    for other in [30u8, 60] {
        let (file, wal) = pending_pair(other, 1020).await;
        let mut events = quiet_history();
        events.push(outflow(1, 940, "801", other));
        events.push(outflow(2, 960, "802", 30));
        let first = recover(&wal, group_history(events), 1000).await.unwrap().unwrap();
        assert_eq!(first.outflow_id, if other == 30 { "801" } else { "802" });
        drop(wal);
        let wal = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
        let agent = MockPipelineAgent::new();
        let lending = Principal::from_slice(&[3]);
        let id = RequestId::new(&[2; 32]);
        let amount = Nat::from(other);
        let second = attempt(&id, &amount, 1020)
            .recover(&agent, lending, &wal)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_ne!(second.outflow_id, first.outflow_id);
        assert_eq!(second.amount, other);
        assert!(
            attempt(&id, &amount, 1020)
                .landed(&agent, lending, &wal, &first.outflow_id)
                .await
                .unwrap_err()
                .contains(&second.outflow_id)
        );
        assert_eq!(
            recover(&wal, MockPipelineAgent::new(), 1000).await.unwrap().unwrap(),
            first
        );
        finish_slice(&wal, "1", first).await;
        finish_slice(&wal, "2", second).await;
        assert_eq!(wal.due_checks(&WithdrawalNetwork::test(), i64::MAX).unwrap().len(), 2);
    }
}

#[tokio::test]
async fn later_request_recovers_an_earlier_peers_outflow_outside_its_own_window() {
    let (_file, wal) = pending_pair(30, 980).await;
    let mut events = quiet_history();
    events.push(outflow(1, 565, "earlier", 30));
    events.push(outflow(2, 960, "later", 30));
    let accepted = recover(&wal, group_history(events), 1000).await.unwrap().unwrap();
    assert_eq!(accepted.outflow_id, "later");
    let id = RequestId::new(&[2; 32]);
    let amount = 30u8.into();
    let peer = wal.bound_withdrawal(&attempt(&id, &amount, 980)).unwrap().unwrap();
    assert_eq!(peer.outflow_id, "earlier");
}

#[tokio::test]
async fn incomplete_duplicate_extra_or_out_of_window_events_cannot_close_a_group() {
    for extra in [vec![("801", 960)], vec![("802", 960), ("803", 970)], vec![("802", 590)]] {
        let (_file, wal) = pending_pair(30, 1020).await;
        let mut events = quiet_history();
        events.push(outflow(1, 581, "801", 30));
        for (id, at) in extra {
            events.push(outflow(events.len() as u8, at, id, 30));
        }
        assert_eq!(recover(&wal, group_history(events), 1000).await, None);
    }
}

#[tokio::test]
async fn overlapping_requests_keep_independent_evidence_and_reject_incomplete_matches() {
    for peer_event in [false, true] {
        let (_file, wal) = pending_pair(30, 1020).await;
        let mut events = quiet_history();
        if peer_event {
            events.push(outflow(1, 1130, "peer", 30));
        }
        events.push(event(
            events.len() as u8,
            1200,
            ProtocolEventType::EmergencyPauseUpdated(false),
        ));
        assert!(matches!(
            recover(&wal, agent_with_history(events), 1000).await,
            Some(Err(WithdrawFailure::NotExecuted(_)))
        ));
    }
    for (at, other, expected) in [(581, 30, true), (940, 10, true), (940, 30, false), (940, 60, false)] {
        let (_file, wal) = pending_pair(other, 1020).await;
        let mut events = quiet_history();
        events.push(outflow(1, at, "801", 30));
        let result = recover(&wal, agent_with_history(events), 1000).await;
        assert_eq!(
            result.map(Result::unwrap).map(|a| a.outflow_id),
            expected.then(|| "801".to_string())
        );
    }
}

#[tokio::test]
async fn a_duplicate_outflow_rolls_back_the_whole_group() {
    let (_file, wal) = pending_pair(30, 1020).await;
    let id = RequestId::new(&[1; 32]);
    let amount = 30u8.into();
    let request = attempt(&id, &amount, 1000);
    let pending = wal.overlapping_withdrawals(&request).unwrap();
    assert_eq!(pending.len(), 2);
    let accepted = WithdrawAccepted {
        amount: 30u8.into(),
        outflow_id: "duplicate".into(),
        accepted_at: Some(950),
    };
    assert!(
        wal.bind_withdrawals(&request, &pending, &[accepted.clone(), accepted])
            .is_err()
    );
    assert!(wal.bound_withdrawal(&request).unwrap().is_none());
    assert_eq!(wal.overlapping_withdrawals(&request).unwrap(), pending);
}

#[tokio::test]
async fn landed_checks_ownership_before_assigning_overlapping_outflows() {
    let id = RequestId::new(&[1; 32]);
    let amount = 30u8.into();
    let request = attempt(&id, &amount, 1000);
    let lending = Principal::from_slice(&[3]);
    let (_file, wal) = pending_pair(30, 1020).await;
    let mut events = quiet_history();
    events.push(outflow(1, 940, "801", 30));
    assert!(
        request
            .landed(&group_history(events.clone()), lending, &wal, "801")
            .await
            .is_err()
    );
    events.push(outflow(2, 960, "802", 30));
    let accepted = request
        .landed(&group_history(events), lending, &wal, "802")
        .await
        .unwrap();
    assert_eq!(accepted.outflow_id, "802");

    let (_file, wal) = pending_pair(10, 1020).await;
    let mut events = quiet_history();
    events.push(outflow(1, 940, "capped", 25));
    let accepted = request
        .landed(&group_history(events), lending, &wal, "capped")
        .await
        .unwrap();
    assert_eq!(accepted.amount, 25u8);
}

#[test]
fn previous_submission_requires_the_exact_outflow_in_its_own_window() {
    use super::super::ingress::previous_outflow;
    let lookup = |events: &[ProtocolEvent], receiver| {
        previous_outflow(events, 880..=1120, key(), receiver, &100u8.into(), "paid")
    };
    let valid = outflow(2, 960, "paid", 90);
    let events = [outflow(1, 900, "other", 60), valid.clone()];
    assert_eq!(lookup(&events, destination()).unwrap().amount, 90u8);
    assert!(lookup(&events, Principal::anonymous()).is_err());
    assert!(lookup(&[outflow(1, 1200, "paid", 90)], destination()).is_err());
    assert!(lookup(&[outflow(1, 960, "paid", 101)], destination()).is_err());
    assert!(lookup(&[valid.clone(), valid], destination()).is_err());
}

#[test]
fn an_expired_withdrawal_stays_unresolved_without_its_own_receipt() {
    let mut op = operation(SupplyPhase::Withdrawing {
        profile: pool(),
        shares_before: Some(200u8.into()),
        amount: Nat::from(100u64),
        expiry: 1000,
    });
    op.review_expired_withdrawal(1119);
    assert!(matches!(op.phase, SupplyPhase::Withdrawing { .. }));
    op.review_expired_withdrawal(1121);
    assert!(matches!(op.phase, SupplyPhase::NeedsReview { .. }));
    assert!(op.active());
}

#[test]
fn signed_withdrawals_retry_after_expiry_until_the_review_deadline() {
    let mut op = operation(SupplyPhase::Withdrawing {
        profile: key().profile,
        shares_before: Some(100u8.into()),
        amount: 30u8.into(),
        expiry: 1000,
    });
    op.created_at = 940;
    op.withdrawal_ingress = Some(RequestId::new(&[1; 32]));
    op.review_expired_withdrawal(1121);
    assert!(op.can_advance());
    op.review_started_at = Some(5_000);
    op.review_expired_withdrawal(5_001);
    assert!(op.can_advance());
    op.review_expired_withdrawal(5_000 + super::super::OPERATION_REVIEW_SECS + 1);
    assert!(matches!(op.phase, SupplyPhase::NeedsReview { .. }));
}

#[tokio::test]
async fn certified_withdrawal_outcomes_take_precedence_before_expiry() {
    let (_file, wal) = journal();
    let reply: Result<LendingOutflow, ProtocolError> = Ok(LendingOutflow {
        id: "paid".into(),
        amount: 30u8.into(),
    });
    let accepted = agent_with_status(RequestStatusResponse::Replied(ReplyResponse {
        arg: candid::encode_one(reply).unwrap(),
    }));
    assert_eq!(
        recover_with_baseline(&wal, accepted, u64::MAX, None).await,
        Some(Ok(WithdrawAccepted {
            accepted_at: None,
            outflow_id: "paid".into(),
            amount: 30u8.into(),
        }))
    );
    let rejected = agent_with_status(RequestStatusResponse::Rejected(RejectResponse {
        reject_code: RejectCode::DestinationInvalid,
        reject_message: String::new(),
        error_code: None,
    }));
    assert!(matches!(
        recover(&wal, rejected, u64::MAX).await,
        Some(Err(WithdrawFailure::NotExecuted(_)))
    ));
    assert_eq!(
        recover(&wal, agent_with_status(RequestStatusResponse::Unknown), u64::MAX).await,
        None
    );
    assert_eq!(
        recover(&wal, agent_with_status(RequestStatusResponse::Processing), 1000).await,
        None
    );
}

#[tokio::test]
async fn quiet_history_releases_only_an_unchanged_position() {
    let (_file, wal) = journal();
    for shares in [100, 70] {
        let mut agent = agent_with_history(quiet_history());
        agent
            .expect_call_update::<Option<LendingPositionView>>()
            .once()
            .return_once(move |_, _, _| Ok(Some(position(shares))));
        let result = recover(&wal, agent, 1000).await;
        if shares == 100 {
            assert!(matches!(result, Some(Err(WithdrawFailure::NotExecuted(_)))));
        } else {
            assert_eq!(result, None);
        }
    }
}

#[tokio::test]
async fn incomplete_or_masked_history_cannot_release_an_expired_withdrawal() {
    let (_file, wal) = journal();
    for extra in [credit(), event(2, 960, ProtocolEventType::EmergencyPauseUpdated(false))] {
        let mut events = quiet_history();
        events.push(extra);
        assert_eq!(recover(&wal, agent_with_history(events), 1000).await, None);
    }
    assert_eq!(recover(&wal, agent_with_history(vec![]), 1000).await, None);
}

#[tokio::test]
async fn a_credit_during_the_position_read_keeps_the_claim() {
    let (_file, wal) = journal();
    let mut agent = agent_with_status(RequestStatusResponse::Unknown);
    let anchor = quiet_history().pop().unwrap();
    let query_anchor = anchor.clone();
    agent
        .expect_call_query::<Vec<(Nat, ProtocolEvent)>>()
        .returning(move |_, _, args| {
            let (start, _): (Nat, u64) = candid::decode_args(&args).unwrap();
            Ok(if start == 0u8 {
                vec![(start, query_anchor.clone())]
            } else {
                vec![]
            })
        });
    let mut sequence = mockall::Sequence::new();
    for page in [vec![(0u8.into(), anchor)], vec![]] {
        agent
            .expect_call_update::<Vec<(Nat, ProtocolEvent)>>()
            .once()
            .in_sequence(&mut sequence)
            .return_once(move |_, _, _| Ok(page));
    }
    agent
        .expect_call_update::<Option<LendingPositionView>>()
        .once()
        .in_sequence(&mut sequence)
        .return_once(|_, _, _| Ok(Some(position(100))));
    agent
        .expect_call_update::<Vec<(Nat, ProtocolEvent)>>()
        .once()
        .in_sequence(&mut sequence)
        .return_once(|_, _, args| {
            assert_eq!(candid::decode_args::<(Nat, u64)>(&args).unwrap(), (1u8.into(), 1));
            Ok(vec![(1u8.into(), credit())])
        });
    assert_eq!(recover(&wal, agent, 1000).await, None);
}

#[tokio::test]
async fn a_concurrent_position_claim_invalidates_the_balance_read() {
    let (file, wal) = journal();
    let other = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let mut agent = agent_with_history(quiet_history());
    agent
        .expect_call_update::<Option<LendingPositionView>>()
        .once()
        .return_once(move |_, _, _| {
            other
                .track_withdrawal(RequestId::new(&[9; 32]), key().profile, pool(), destination(), 2000)
                .unwrap();
            Ok(Some(position(100)))
        });
    assert_eq!(recover(&wal, agent, 1000).await, None);
}

#[tokio::test]
async fn a_complete_empty_call_window_releases_without_a_balance_read() {
    let (_file, wal) = journal();
    let mut events = quiet_history();
    events.push(event(1, 1200, ProtocolEventType::EmergencyPauseUpdated(false)));
    assert!(matches!(
        recover(&wal, agent_with_history(events), 1000).await,
        Some(Err(WithdrawFailure::NotExecuted(_)))
    ));
}

#[tokio::test]
async fn an_outflow_must_belong_to_this_request_alone() {
    let mut events = quiet_history();
    events.push(outflow(1, 580, "outflow", 30));
    for ids in [vec![1], vec![2], vec![1, 2]] {
        let (_file, wal) = journal();
        for id in &ids {
            wal.track_withdrawal(RequestId::new(&[*id; 32]), key().profile, pool(), destination(), 1000)
                .unwrap();
        }
        let result = recover(&wal, agent_with_history(events.clone()), 1000).await;
        if ids == [1] {
            assert_eq!(result.unwrap().unwrap().outflow_id, "outflow");
        } else {
            assert_eq!(result, None);
        }
    }
}

#[tokio::test]
async fn a_saved_outflow_cannot_hide_or_replace_a_later_slice() {
    let (_file, wal) = overlapping_attempts();
    for amount in [60, 30] {
        let mut events = quiet_history();
        events.push(outflow(1, 900, "801", amount));
        events.push(outflow(2, 960, "802", 30));
        let result = recover(&wal, agent_with_history(events.clone()), 1000).await;
        assert_eq!(result.unwrap().unwrap().outflow_id, "802");
        events.push(outflow(3, 990, "803", 30));
        assert_eq!(recover(&wal, agent_with_history(events), 1000).await, None);
    }
    wal.track_withdrawal(RequestId::new(&[3; 32]), key().profile, pool(), destination(), 1000)
        .unwrap();
    let mut events = quiet_history();
    events.push(outflow(1, 900, "801", 30));
    events.push(outflow(2, 960, "802", 30));
    assert_eq!(recover(&wal, agent_with_history(events), 1000).await, None);
}

#[tokio::test]
async fn missing_starting_shares_allow_status_recovery_but_cannot_prove_an_unchanged_balance() {
    let (_file, wal) = journal();
    let mut op = operation(SupplyPhase::Withdrawing {
        profile: pool(),
        shares_before: None,
        amount: 30u8.into(),
        expiry: 1000,
    });
    op.park("check withdrawal");
    let saved = serde_json::to_value(&op).unwrap();
    assert!(
        saved
            .pointer("/phase/NeedsReview/previous/Withdrawing/shares_before")
            .is_none()
    );
    let restored: SupplyOperation = serde_json::from_value(saved).unwrap();
    let SupplyPhase::Withdrawing {
        shares_before, expiry, ..
    } = restored.reviewed_phase().unwrap()
    else {
        panic!("expected a saved withdrawal");
    };
    assert!(shares_before.is_none());
    let agent = agent_with_history(quiet_history());
    assert_eq!(
        recover_with_baseline(&wal, agent, *expiry, shares_before.as_ref()).await,
        None
    );
}

#[tokio::test]
async fn operator_landed_finishes_only_with_the_verified_capped_outflow() {
    let (_file, wal) = overlapping_attempts();
    let id = RequestId::new(&[1; 32]);
    let attempt = WithdrawalAttempt {
        id: &id,
        key: key(),
        destination: destination(),
        amount: &100u8.into(),
        shares_before: None,
        token: None,
        expiry: Some(1000),
    };
    let mut events = quiet_history();
    events.push(outflow(1, 900, "801", 90));
    events.push(outflow(2, 920, "web-ui-withdrawal", 15));
    events.push(outflow(3, 960, "capped", 90));
    let mut op = operation(SupplyPhase::Withdrawing {
        profile: key().profile,
        shares_before: None,
        amount: 100u8.into(),
        expiry: 1000,
    });
    op.token = Some(ChainToken::Icp {
        ledger: pool(),
        symbol: "ICP".into(),
        decimals: 8,
        fee: 1u8.into(),
    });
    op.park("lost reply");
    op.created_at = 1;
    let lending = op.lending_canister;
    assert!(op.matches_config(op.owner, lending, &op.ic_url));
    assert!(!op.matches_config(pool(), lending, &op.ic_url));
    assert!(!op.matches_config(op.owner, pool(), &op.ic_url));
    assert!(!op.matches_config(op.owner, lending, "other"));
    assert!(
        attempt
            .landed(&agent_with_history(events.clone()), lending, &wal, "801")
            .await
            .is_err()
    );
    let accepted = attempt
        .landed(&agent_with_history(events), lending, &wal, "capped")
        .await
        .unwrap();
    assert_eq!(accepted.accepted_at, Some(960));
    super::super::SupplyOperations::apply_withdrawal(&mut op, Ok(accepted));
    assert!(!op.review_due());
    assert!(
        matches!(op.phase, SupplyPhase::Accepted { withdrawal } if withdrawal.amount == 90u8 && withdrawal.outflow_id == "capped")
    );
}

#[test]
fn manual_withdrawal_fee_budget_matches_the_accepted_route() {
    use crate::persistance::AcceptedWithdrawal;

    let icp = Principal::from_text(crate::utils::ICP_LEDGER_PRINCIPAL).unwrap();
    for (ledger, budget) in [(icp, 10u8), (pool(), 20u8)] {
        let token = ChainToken::Icp {
            ledger,
            symbol: "T".into(),
            decimals: 8,
            fee: 10u8.into(),
        };
        assert_eq!(AcceptedWithdrawal::payout_fees(ledger, token.fee()), budget);
        for amount in [budget - 1, budget, budget + 1] {
            let accepted = WithdrawAccepted {
                outflow_id: "capped".into(),
                amount: amount.into(),
                accepted_at: None,
            };
            let slice = AcceptedWithdrawal::new(&accepted, &token, pool(), destination(), 100).unwrap();
            assert_eq!(slice.net(), amount.saturating_sub(budget));
        }
    }
}
