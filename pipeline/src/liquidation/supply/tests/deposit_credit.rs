use candid::{CandidType, Encode};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{AccountEntry, LedgerParty, LedgerTransfer};

use super::*;
use crate::persistance::supply_records::HoldingScope;
use crate::liquidation::supply_service::deposit_credit::{
    DepositOutcome, decode_event_page, first_event_at_or_after,
};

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

fn transfer(index: u64, from: Account, to: Account) -> AccountEntry {
    let tx = LedgerTransfer {
        index,
        from: LedgerParty::Account(from),
        to: LedgerParty::Account(to),
        amount: Nat::from(100u8),
        memo: None,
        timestamp_nanos: None,
    };
    AccountEntry {
        index,
        transfer: Some((tx, None)),
        created_at: None,
        timestamp_nanos: None,
        other: None,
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
    let mut op = operation(crediting());
    op.scan_deposit_page(&[sweep.clone()], subaccount, 10).unwrap();
    assert_eq!(op.deposit_sweep, None);
    assert!(op.scan_deposit_page(&[funding.clone()], subaccount, 10).is_err());
    op.scan_deposit_page(
        &[sweep.clone(), transfer(11, subaccount, main), funding.clone()],
        subaccount,
        10,
    )
    .unwrap();
    assert_eq!(op.deposit_sweep, None);
    op.scan_deposit_page(&[funding.clone()], subaccount, 10).unwrap();
    assert_eq!(op.sweep_scan.before, None);
    let entries: Vec<_> = (13..=311)
        .rev()
        .map(|i| transfer(i, subaccount, treasury))
        .chain([sweep, funding])
        .collect();
    for start in [0, 99, 198, 297, 299] {
        let end = (start + 100).min(if start == 299 { 301 } else { 300 });
        op.scan_deposit_page(&entries[start..end], subaccount, 10).unwrap();
        op = serde_json::from_str(&serde_json::to_string(&op).unwrap()).unwrap();
    }
    assert_eq!(op.deposit_sweep, Some(12));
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
    let mut op = operation(crediting());
    assert_eq!(op.match_credit(&decoded[..1], profile, 12).unwrap(), None);
    assert_eq!(op.credit_event_cursor, Some(31));
    assert_eq!(
        op.match_credit(&decoded[1..], profile, 12).unwrap(),
        Some((DepositOutcome::Confirmed, 34))
    );
    assert_eq!(decoded[0].deposit_outcome(pool(), profile, "12"), None);
    assert_eq!(decoded[1].deposit_outcome(pool(), profile, "11"), None);
    assert_eq!(decoded[1].deposit_outcome(pool(), pool(), "12"), None);
    assert_eq!(
        decoded[1].deposit_outcome(pool(), profile, "12"),
        Some(DepositOutcome::Confirmed)
    );
}

#[test]
fn a_late_rejection_releases_only_the_matching_refill_and_preserves_both_fees() {
    let (file, db) = journal();
    let mut op = save_new(
        &db,
        SupplyRequest {
            action: SupplyAction::Deposit {
                source: SupplyWallet::Resupply,
                asset: Some(token().asset_id()),
            },
            ..request()
        },
    );
    op.phase = crediting();
    op.deposit_sweep = Some(12);
    op.park("awaiting deposit credit");
    db.save_supply_operation(&op).unwrap();
    drop(db);
    let db = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let mut op = db.active_supply_operations().unwrap().pop().unwrap();
    assert!(op.can_advance());
    assert!(db.supply_pool_busy(pool()).unwrap());
    use liquidium_pipeline_core::types::lending_bindings::{
        InflowDetails, InflowType, ProtocolError, ProtocolEvent, ProtocolEventType,
    };
    let events = vec![(
        Nat::from(35u8),
        ProtocolEvent {
            id: 35u8.into(),
            user: pool(),
            timestamp: 100,
            event_type: ProtocolEventType::DepositRejected {
                pool: pool(),
                error: ProtocolError::SupplyCapExceeded,
                details: InflowDetails {
                    id: "inflow".into(),
                    inflow_type: InflowType::Deposit,
                    timestamp: 100,
                    amount: 100u8.into(),
                    receiver: pool(),
                    txid: "12".into(),
                },
            },
        },
    )];
    let page = decode_event_page(&Encode!(&events).unwrap()).unwrap();
    let event = &page[0];
    assert_eq!(event.deposit_outcome(pool(), pool(), "11"), None);
    assert_eq!(event.deposit_outcome(Principal::anonymous(), pool(), "12"), None);
    assert_eq!(event.deposit_outcome(pool(), Principal::anonymous(), "12"), None);
    let outcome = op.match_credit(&page, pool(), 12).unwrap();
    op.apply_deposit_outcome(pool(), "10".into(), outcome);
    assert!(matches!(op.phase, SupplyPhase::DepositRejected { event: 35, .. }));
    assert!(op.deposit_profile.is_none());
    db.save_supply_operation(&op).unwrap();
    assert!(!db.supply_pool_busy(pool()).unwrap());
    assert_eq!(db.funded_refills().unwrap()[0].refill_fee_count(), 2);
    assert!(save_new(&db, request()).active());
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
