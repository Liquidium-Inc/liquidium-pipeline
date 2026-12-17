use candid::{CandidType, Encode};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{LedgerParty, LedgerTransfer};

use super::*;
use crate::persistance::supply_records::HoldingScope;
use crate::liquidation::supply_service::deposit_credit::{decode_event_page, deposit_sweep, first_event_at_or_after};

#[derive(CandidType)]
struct Event {
    event_type: EventType,
}

#[derive(CandidType)]
enum EventType {
    DepositConfirmed {
        pool: Principal,
        details: Credit,
    },
    LiquidationSharesCredited {
        pool: Principal,
    },
    LiquidationExecuted {
        request: LiquidationRequest,
        result: LiquidationResult,
    },
}

#[derive(CandidType)]
struct LiquidationRequest {
    collateral_pool_id: Principal,
    collateral_share_receiver: Option<Principal>,
}

#[derive(CandidType)]
struct LiquidationResult {
    id: Nat,
    collateral_share_receiver: Option<Principal>,
}

#[derive(CandidType)]
struct Credit {
    receiver: Principal,
    txid: String,
}

fn transfer(index: u64, from: Account, to: Account) -> LedgerTransfer {
    LedgerTransfer {
        index,
        from: LedgerParty::Account(from),
        to: LedgerParty::Account(to),
        amount: Nat::from(100u8),
        memo: None,
        timestamp_nanos: None,
    }
}

#[test]
fn only_the_first_spend_after_the_funding_block_can_prove_the_deposit_sweep() {
    let treasury = Account::from(pool());
    let subaccount = Account {
        owner: pool(),
        subaccount: Some([3; 32]),
    };
    let main = Account::from(Principal::from_slice(&[1]));
    let funding = transfer(10, main, subaccount);
    let sweep = transfer(12, subaccount, treasury);
    assert_eq!(
        deposit_sweep(&[sweep.clone(), funding.clone()], subaccount, 10),
        Some(12)
    );
    assert_eq!(deposit_sweep(&[sweep.clone()], subaccount, 10), None);
    assert_eq!(
        deposit_sweep(&[sweep, funding, transfer(11, subaccount, main)], subaccount, 10),
        None
    );
}

#[test]
fn candid_event_page_distinguishes_the_deposit_credit_from_liquidation_shares() {
    let profile = Principal::from_slice(&[1]);
    let events = vec![
        (
            Nat::from(30u64),
            Event {
                event_type: EventType::LiquidationSharesCredited { pool: pool() },
            },
        ),
        (
            Nat::from(34u64),
            Event {
                event_type: EventType::DepositConfirmed {
                    pool: pool(),
                    details: Credit {
                        receiver: profile,
                        txid: "12".into(),
                    },
                },
            },
        ),
    ];
    let decoded = decode_event_page(&Encode!(&events).unwrap()).unwrap();
    assert_eq!(decoded.iter().map(|event| event.id).collect::<Vec<_>>(), vec![30, 34]);
    assert!(!decoded[0].confirms_deposit(pool(), profile, "12"));
    assert!(!decoded[1].confirms_deposit(pool(), profile, "11"));
    assert!(!decoded[1].confirms_deposit(pool(), pool(), "12"));
    assert!(decoded[1].confirms_deposit(pool(), profile, "12"));
}

#[tokio::test]
async fn credit_cursor_skips_old_sparse_events_and_keeps_the_first_recent_one() {
    let ids = [(25_000, false), (85_000, false), (85_100, true), (99_000, true)];
    let start = first_event_at_or_after(|offset| async move {
        Ok(ids
            .iter()
            .find(|(id, _)| *id >= offset)
            .and_then(|(id, recent)| (!recent).then_some(*id)))
    })
    .await
    .unwrap();
    assert_eq!(start, 85_001);
    assert_eq!(ids.iter().find(|(id, _)| *id >= start), Some(&(85_100, true)));
}

#[test]
fn liquidation_events_distinguish_token_and_share_payout_scope() {
    let profile = Principal::from_slice(&[1]);
    let events = [Some(profile), None]
        .into_iter()
        .enumerate()
        .map(|(index, receiver)| {
            (
                Nat::from(index as u64),
                Event {
                    event_type: EventType::LiquidationExecuted {
                        request: LiquidationRequest {
                            collateral_pool_id: pool(),
                            collateral_share_receiver: receiver,
                        },
                        result: LiquidationResult {
                            id: Nat::from(42u8),
                            collateral_share_receiver: None,
                        },
                    },
                },
            )
        })
        .collect::<Vec<_>>();
    let decoded = decode_event_page(&Encode!(&events).unwrap()).unwrap();
    assert_eq!(
        decoded[0].liquidation_scope,
        Some((42, HoldingScope::Shares { pool: pool(), profile }))
    );
    assert_eq!(decoded[1].liquidation_scope, Some((42, HoldingScope::NoShares)));
}
