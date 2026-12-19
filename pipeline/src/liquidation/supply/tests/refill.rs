//! Checks refill recovery without submitting a live transfer.
use super::super::deposit::{RefillCapacity, deposit_budget};
use super::*;
use crate::outbound::driver::LedgerTransferAttempt;
use ic_agent::{
    RequestId,
    agent::{ReplyResponse, RequestStatusResponse},
};
use icrc_ledger_types::icrc1::{account::Account, transfer::TransferError};
use liquidium_pipeline_connectors::{
    backend::{
        icp_backend::IcpBackendImpl,
        ledger_history_backend::{AccountEntry, LedgerParty, LedgerTransfer},
    },
    outbound::IcpSend,
    pipeline_agent::MockPipelineAgent,
};
use liquidium_pipeline_core::{account::model::ChainAccount, ray_math::RAY, tokens::chain_token::ChainToken};

fn token() -> ChainToken {
    ChainToken::Icp {
        ledger: Principal::from_slice(&[11]),
        symbol: "ICP".into(),
        decimals: 8,
        fee: 10u8.into(),
    }
}

fn deposit(source: SupplyWallet) -> SupplyAction {
    SupplyAction::Deposit {
        source,
        asset: Some(token().asset_id()),
    }
}

fn refill(attempt: LedgerTransferAttempt) -> SupplyOperation {
    let mut op = operation(funding());
    op.request.action = deposit(SupplyWallet::Resupply);
    op.token = Some(token());
    op.funding_attempt = attempt;
    let SupplyPhase::Funding { prepared, .. } = &mut op.phase else {
        unreachable!()
    };
    prepared.payload = serde_json::to_string(&IcpSend {
        ledger: Principal::from_slice(&[11]),
        to: ChainAccount::Icp(Account {
            owner: pool(),
            subaccount: Some([3; 32]),
        }),
        amount: 100u8.into(),
        fee: Some(10u8.into()),
        created_at_time_nanos: 12345,
    })
    .unwrap();
    op
}

fn status_agent(status: RequestStatusResponse) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_read_ingress_status()
        .once()
        .return_once(move |ledger, id| {
            assert_eq!(ledger, Principal::from_slice(&[11]));
            assert_eq!(*id, RequestId::new(&[2; 32]));
            Ok(status)
        });
    agent
}

fn refill_transfer(index: u64, subaccount: u8, amount: u8, created_at: u64) -> AccountEntry {
    let transfer = LedgerTransfer {
        index,
        from: LedgerParty::Account(pool().into()),
        to: LedgerParty::Account(Account {
            owner: pool(),
            subaccount: Some([subaccount; 32]),
        }),
        amount: amount.into(),
        memo: None,
        timestamp_nanos: Some(12350),
    };
    AccountEntry {
        index,
        timestamp_nanos: transfer.timestamp_nanos,
        created_at: Some(created_at),
        transfer: Some((transfer, None)),
        other: None,
    }
}

#[tokio::test]
async fn a_trader_deposit_invalidates_a_swap_read_even_if_it_settles_before_the_reply() {
    use crate::accounting::trader::funds;
    for settle in [false, true] {
        let (_file, db) = journal();
        let db = std::sync::Arc::new(db);
        let mut op = refill(LedgerTransferAttempt::First);
        op.request.action = deposit(SupplyWallet::Trader);
        save_new(&db, op.request.clone());
        let ledger = Principal::from_slice(&[11]);
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_update::<Nat>()
            .once()
            .return_once(|_, _, _| Ok(110u8.into()));
        op.wallet_funds = Some(funds(db.as_ref(), &agent, pool(), ledger).await.unwrap());
        let writer = db.clone();
        agent.expect_call_update::<Nat>().once().return_once(move |_, _, _| {
            writer.save_supply_operation(&op).unwrap();
            if settle {
                op.phase = crediting();
                writer.save_supply_operation(&op).unwrap();
            }
            Ok(110u8.into())
        });
        assert!(funds(db.as_ref(), &agent, pool(), ledger).await.is_err());
    }
}

#[tokio::test]
async fn ineligible_replay_finds_only_the_saved_transfer_after_ingress_expires() {
    for with_id in [false, true] {
        let mut op = refill(LedgerTransferAttempt::Replay);
        let agent = if with_id {
            op.transfer_ingress = Some(RequestId::new(&[2; 32]));
            status_agent(RequestStatusResponse::Unknown)
        } else {
            MockPipelineAgent::new()
        };
        op.blocked_funding(&agent, |before| async move {
            Ok(match before {
                None => vec![
                    refill_transfer(20, 2, 100, 12345),
                    refill_transfer(19, 3, 99, 12345),
                    refill_transfer(18, 3, 100, 12344),
                ],
                Some(18) => vec![refill_transfer(17, 3, 100, 12345)],
                _ => panic!("unexpected cursor"),
            })
        })
        .await
        .unwrap();
        assert!(matches!(op.phase, SupplyPhase::Crediting { transfer, subaccount, .. }
            if transfer == "17" && subaccount == vec![3; 32]));
    }
}

#[tokio::test]
async fn every_funding_wallet_requires_the_saved_ledger_and_destination_to_match() {
    use crate::liquidation::supply_adapter::VerifiedDeposit;

    let mut route = VerifiedDeposit {
        pool: pool(),
        subaccount: [3; 32],
        pools: Vec::new(),
    };
    for source in [
        SupplyWallet::Main,
        SupplyWallet::Trader,
        SupplyWallet::Recovery,
        SupplyWallet::Bridge,
        SupplyWallet::Resupply,
    ] {
        let mut op = refill(LedgerTransferAttempt::Replay);
        op.request.action = deposit(source);
        assert!(op.funding_for(&route).unwrap().is_some());
        route.subaccount = [4; 32];
        assert!(op.funding_for(&route).unwrap().is_none());
        op.blocked_funding(&MockPipelineAgent::new(), |_| async {
            Ok(vec![refill_transfer(17, 3, 100, 12345)])
        })
        .await
        .unwrap();
        assert!(matches!(op.phase, SupplyPhase::Crediting { subaccount, .. } if subaccount == vec![3; 32]));

        route.subaccount = [3; 32];
        let mut op = refill(LedgerTransferAttempt::First);
        op.request.action = deposit(source);
        let Some(ChainToken::Icp { ledger, .. }) = &mut op.token else {
            unreachable!()
        };
        *ledger = Principal::anonymous();
        assert!(op.funding_for(&route).unwrap().is_none());
        op.blocked_funding(&MockPipelineAgent::new(), |_| async { panic!("no prior send") })
            .await
            .unwrap();
        assert!(matches!(op.phase, SupplyPhase::Rejected { .. }));
    }
}

#[tokio::test]
async fn a_frozen_deposit_recovers_only_the_transfer_from_its_saved_subaccount() {
    let mut op = refill(LedgerTransferAttempt::Replay);
    op.request.action = deposit(SupplyWallet::Recovery);
    let SupplyPhase::Funding { source_account, .. } = &mut op.phase else {
        unreachable!()
    };
    let recovery = Account {
        owner: pool(),
        subaccount: Some([7; 32]),
    };
    *source_account = recovery;
    op.blocked_funding(&MockPipelineAgent::new(), |_| async {
        let mut landed = refill_transfer(20, 3, 100, 12345);
        landed.transfer.as_mut().unwrap().0.from = LedgerParty::Account(recovery);
        Ok(vec![refill_transfer(21, 3, 100, 12345), landed])
    })
    .await
    .unwrap();
    assert!(matches!(op.phase, SupplyPhase::Crediting { transfer, .. } if transfer == "20"));
}

#[tokio::test]
async fn ineligible_refill_releases_only_an_unsent_transfer() {
    let mut first = refill(LedgerTransferAttempt::First);
    first
        .blocked_funding(&MockPipelineAgent::new(), |_| async { Ok(vec![]) })
        .await
        .unwrap();
    assert!(!first.reserves_pool());
    let mut replay = refill(LedgerTransferAttempt::Replay);
    assert!(
        replay
            .blocked_funding(&MockPipelineAgent::new(), |_| async { Ok(vec![]) })
            .await
            .is_err()
    );
    assert!(replay.reserves_pool());
    replay.transfer_ingress = Some(RequestId::new(&[2; 32]));
    let agent = status_agent(RequestStatusResponse::Unknown);
    assert!(replay.blocked_funding(&agent, |_| async { Ok(vec![]) }).await.is_err());
    assert!(matches!(replay.phase, SupplyPhase::Funding { .. }));
    assert!(replay.reserves_pool());
}

#[tokio::test]
async fn ineligible_replay_can_recover_the_original_receipt_without_resending() {
    for reply in [
        Ok(Nat::from(14u8)),
        Err(TransferError::Duplicate {
            duplicate_of: 14u8.into(),
        }),
    ] {
        let mut op = refill(LedgerTransferAttempt::Replay);
        op.transfer_ingress = Some(RequestId::new(&[2; 32]));
        let agent = status_agent(RequestStatusResponse::Replied(ReplyResponse {
            arg: candid::encode_one(reply).unwrap(),
        }));
        op.blocked_funding(&agent, |_| async { panic!("already confirmed") })
            .await
            .unwrap();
        assert!(matches!(op.phase, SupplyPhase::Crediting { transfer, subaccount, .. }
            if transfer == "14" && subaccount == vec![3; 32]));
    }
}

#[test]
fn stale_first_refills_expire_but_replays_and_manual_operations_remain_reserved() {
    let mut first = refill(LedgerTransferAttempt::First);
    assert!(!first.expire_unsent_refill());
    first.created_at -= 2 * super::super::LEDGER_WINDOW_SECS;
    let mut replay = first.clone();
    replay.funding_attempt = LedgerTransferAttempt::Replay;
    let mut manual = first.clone();
    manual.request.action = request().action;
    assert!(first.expire_unsent_refill());
    assert!(!first.reserves_pool());
    for mut saved in [replay, manual] {
        assert!(!saved.expire_unsent_refill());
        saved.park("timed out");
        assert!(saved.reserves_pool());
    }
}

#[tokio::test]
async fn live_fees_size_manual_all_and_refills_without_mutating_the_registry() {
    let registry = token();
    let capacity = RefillCapacity::new(false, &RAY.into(), &0u8.into(), None).unwrap();
    for (fee, expected) in [(20u8, None), (5, Some(Nat::from(15u8)))] {
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_query::<Nat>()
            .once()
            .return_once(move |ledger, method, _| {
                assert_eq!(*ledger, Principal::from_slice(&[11]));
                assert_eq!(method, "icrc1_fee");
                Ok(fee.into())
            });
        let backend = IcpBackendImpl::new(std::sync::Arc::new(agent));
        let budget = deposit_budget(&backend, registry.clone(), &20u8.into()).await.unwrap();
        let all = super::super::prepare::requested_amount(budget.token, "all", budget.value).unwrap();
        assert_eq!(all.token.fee(), fee);
        assert_eq!(all.value, 20u8 - fee);
        assert_eq!(capacity.transfer(&20u8.into(), &all.token.fee()), expected);
        assert_eq!(registry.fee(), 10u8);
    }
}

#[tokio::test]
async fn overdue_replays_keep_the_claim_and_can_still_recover_the_original_receipt() {
    let (_file, db) = journal();
    let mut unsent = refill(LedgerTransferAttempt::First);
    unsent.created_at = 0;
    unsent.restart_review();
    let sender = liquidium_pipeline_core::outbound::MockOutboundSender::new();
    super::super::send_deposit_funding(&db, &mut unsent, &sender, vec![3; 32])
        .await
        .unwrap();
    assert!(matches!(unsent.phase, SupplyPhase::Rejected { .. }));
    for source in [SupplyWallet::Resupply, SupplyWallet::Main] {
        let mut op = refill(LedgerTransferAttempt::Replay);
        op.request.action = deposit(source);
        op.created_at = 0;
        let mut saved = op.clone();
        super::super::send_deposit_funding(&db, &mut op, &sender, vec![3; 32])
            .await
            .unwrap();
        assert!(matches!(op.phase, SupplyPhase::NeedsReview { .. }));
        assert!(op.reserves_pool());
        op.recheck();
        assert_eq!(op.funding_attempt, LedgerTransferAttempt::Replay);
        let SupplyPhase::Funding { prepared, .. } = saved.phase.clone() else {
            unreachable!()
        };
        let mut retry = liquidium_pipeline_core::outbound::MockOutboundSender::new();
        retry.expect_settle().once().return_once(move |transfer| {
            assert_eq!(transfer.identity, prepared.identity);
            assert_eq!(transfer.payload, prepared.payload);
            liquidium_pipeline_core::outbound::SendOutcome::Landed { receipt: "17".into() }
        });
        super::super::send_deposit_funding(&db, &mut op, &retry, vec![3; 32])
            .await
            .unwrap();
        assert!(matches!(op.phase, SupplyPhase::Crediting { .. }));
        saved
            .blocked_funding(&MockPipelineAgent::new(), |_| async {
                Ok(vec![refill_transfer(17, 3, 100, 12345)])
            })
            .await
            .unwrap();
        assert!(matches!(saved.phase, SupplyPhase::Crediting { .. }));
        assert!(!saved.review_due());
    }
}
