use std::sync::Arc;

use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::{AccountEntry, MockLedgerHistoryBackend, OtherMovement},
    pipeline_agent::MockPipelineAgent,
};

use super::*;
use crate::liquidation::{
    ledger_party_utils::default_account_id_hex,
    share_position_adapter::{LendingSharePositions, SharePositions},
};

fn query(outflow: &str) -> PayoutQuery {
    PayoutQuery::for_withdrawal(
        ChainToken::Icp {
            ledger: Principal::from_slice(&[1]),
            symbol: "TOKEN".into(),
            decimals: 8,
            fee: Nat::from(1u8),
        },
        Principal::from_slice(&[2]),
        Principal::from_slice(&[3]),
        outflow.into(),
        10,
        &Nat::from(100u8),
    )
}

fn transfer(index: u64, from: Account, to: Account, amount: u8, memo: Option<&str>) -> LedgerTransfer {
    LedgerTransfer {
        index,
        from: LedgerParty::Account(from),
        to: LedgerParty::Account(to),
        amount: Nat::from(amount),
        memo: memo.map(|memo| memo.as_bytes().to_vec()),
        timestamp_nanos: None,
    }
}

fn history(
    destination: Principal,
    payouts: Vec<LedgerTransfer>,
    subaccount_history: Vec<LedgerTransfer>,
) -> MockLedgerHistoryBackend {
    let mut history = MockLedgerHistoryBackend::new();
    history.expect_recent_transfers().returning(move |_, account, _| {
        Ok(if account == Account::from(destination) {
            payouts.clone()
        } else {
            subaccount_history.clone()
        })
    });
    history
}

fn entry(tx: LedgerTransfer) -> AccountEntry {
    AccountEntry {
        timestamp_nanos: tx.timestamp_nanos,
        index: tx.index,
        transfer: Some((tx, Some(Nat::from(2u8)))),
        other: None,
        created_at: None,
    }
}

#[tokio::test]
async fn two_equal_withdrawals_match_their_own_payouts_even_when_the_earlier_one_arrives_last() {
    let first = query("withdraw_1");
    let mut second = query("withdraw_2");
    second.after_index = 11;
    let subaccount = Account {
        owner: first.pool,
        subaccount: Some([7; 32]),
    };
    let first_credit = transfer(13, first.pool.into(), subaccount, 99, Some("withdraw_1"));
    let first_payout = transfer(14, subaccount, first.destination.into(), 98, None);
    let second_payout = transfer(12, first.pool.into(), first.destination.into(), 98, Some("withdraw_2"));
    let history = history(
        first.destination,
        vec![first_payout.clone(), second_payout],
        vec![first_payout, first_credit],
    );
    let ledger = Principal::from_slice(&[1]);

    assert!(
        matches!(find_payout(&history, ledger, &first).await.unwrap(), PayoutEvidence::Matched(tx) if tx.index == 14)
    );
    assert!(
        matches!(find_payout(&history, ledger, &second).await.unwrap(), PayoutEvidence::Matched(tx) if tx.index == 12)
    );
}

#[tokio::test]
async fn a_sweep_with_a_different_credit_or_unclear_amount_is_ambiguous() {
    let query = query("withdraw_1");
    let subaccount = Account {
        owner: query.pool,
        subaccount: Some([7; 32]),
    };
    let payout = transfer(15, subaccount, query.destination.into(), 98, None);
    for (memo, amount) in [("withdraw_2", 99), ("withdraw_1", 98)] {
        let credit = transfer(14, query.pool.into(), subaccount, amount, Some(memo));
        let history = history(query.destination, vec![payout.clone()], vec![payout.clone(), credit]);
        assert!(matches!(
            find_payout(&history, Principal::from_slice(&[1]), &query)
                .await
                .unwrap(),
            PayoutEvidence::Ambiguous,
        ));
    }
}

#[tokio::test]
async fn the_watcher_cannot_claim_a_manual_payout_with_the_same_amount() {
    let manual = query("withdraw_1");
    let watcher = query("withdraw_2");
    let subaccount = Account {
        owner: manual.pool,
        subaccount: Some([7; 32]),
    };
    let credit = transfer(13, manual.pool.into(), subaccount, 99, Some("withdraw_1"));
    let payout = transfer(14, subaccount, manual.destination.into(), 98, None);
    let positions = LendingSharePositions::new(
        Arc::new(MockPipelineAgent::new()),
        Arc::new(history(manual.destination, vec![payout.clone()], vec![payout, credit])),
        Principal::anonymous(),
        Principal::anonymous(),
    );

    assert_eq!(positions.arrived(watcher).await.unwrap(), None);
    assert_eq!(positions.arrived(manual).await.unwrap(), Some(Nat::from(98u8)));
}

#[test]
fn matching_memos_do_not_override_the_destination_or_amount_bounds() {
    let query = query("withdraw_1");
    let valid = transfer(12, query.pool.into(), query.destination.into(), 99, Some("withdraw_1"));
    assert!(query.matches_bounds(&valid));
    for amount in [96u8, 101u8] {
        let payout = LedgerTransfer {
            amount: Nat::from(amount),
            ..valid.clone()
        };
        assert!(!query.matches_bounds(&payout));
    }
    let other_wallet = LedgerTransfer {
        to: LedgerParty::Account(Account::from(Principal::anonymous())),
        ..valid
    };
    assert!(!query.matches_bounds(&other_wallet));
}

#[tokio::test]
async fn an_icp_payout_requires_the_correct_block_window_sender_and_memo() {
    let query = query("withdraw_1");
    let mut payout = transfer(12, query.pool.into(), query.destination.into(), 99, Some("withdraw_1"));
    payout.from = LedgerParty::AccountId(default_account_id_hex(query.pool));
    payout.to = LedgerParty::AccountId(default_account_id_hex(query.destination));
    let ledger = Principal::from_slice(&[1]);
    let matching = history(query.destination, vec![payout.clone()], vec![]);
    assert!(matches!(
        find_payout(&matching, ledger, &query).await.unwrap(),
        PayoutEvidence::Matched(_)
    ));

    let mut old = payout.clone();
    old.index = query.after_index;
    let mut other_sender = payout.clone();
    other_sender.from = LedgerParty::AccountId(default_account_id_hex(Principal::anonymous()));
    payout.memo = Some(b"liq_55".to_vec());
    let wrong = history(query.destination, vec![old, other_sender, payout], vec![]);
    assert!(!matches!(
        find_payout(&wrong, ledger, &query).await.unwrap(),
        PayoutEvidence::Matched(_)
    ));
}

#[test]
fn sweep_carries_dust_and_excludes_a_credit_after_the_snapshot() {
    let q = query("withdraw_1");
    let source = sweep::source(q.pool, q.destination);
    let payout = transfer(15, source, q.destination.into(), 100, None);
    let mut history = vec![
        entry(payout.clone()),
        entry(transfer(14, q.pool.into(), source, 80, Some("later"))),
        entry(transfer(13, q.pool.into(), source, 101, Some("withdraw_1"))),
        entry(transfer(12, q.pool.into(), source, 1, Some("dust"))),
    ];
    let parts = sweep::prove(q.pool, q.destination, &payout, &history).unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].net, 1u8);
    assert_eq!(parts[1].net, 99u8);
    history.pop();
    assert!(sweep::prove(q.pool, q.destination, &payout, &history).is_none());
}

#[test]
fn foreign_credits_pay_their_fee_without_claiming_an_outflow() {
    let q = query("withdraw_1");
    let source = sweep::source(q.pool, q.destination);
    let payout = transfer(15, source, q.destination.into(), 100, None);
    let mut mint = entry(transfer(10, q.pool.into(), source, 4, None));
    mint.transfer = None;
    mint.other = Some(OtherMovement::Credit(LedgerParty::Account(source), 4u8.into()));
    let mut approval = mint.clone();
    approval.index = 11;
    approval.other = Some(OtherMovement::Debit(LedgerParty::Account(source), Some(1u8.into())));
    let history = vec![
        entry(payout.clone()),
        entry(transfer(14, q.pool.into(), source, 101, Some("withdraw_1"))),
        entry(transfer(
            13,
            Principal::anonymous().into(),
            source,
            1,
            Some("withdraw_1"),
        )),
        entry(transfer(12, source, q.destination.into(), 1, None)),
        approval,
        mint,
    ];
    let parts = sweep::prove(q.pool, q.destination, &payout, &history).unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].input.index, 14);
    assert_eq!(parts[0].net, 99u8);
}

#[test]
fn a_dust_input_can_pay_its_entire_value_in_sweep_fees() {
    let q = query("w");
    let source = sweep::source(q.pool, q.destination);
    let payout = transfer(15, source, q.destination.into(), 51, None);
    let mut sweep_entry = entry(payout.clone());
    sweep_entry.transfer.as_mut().unwrap().1 = Some(100u64.into());
    let history = [
        sweep_entry,
        entry(transfer(14, q.pool.into(), source, 150, Some("w"))),
        entry(transfer(13, q.pool.into(), source, 1, Some("dust"))),
    ];
    let parts = sweep::prove(q.pool, q.destination, &payout, &history).unwrap();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].net, 0u8);
    assert_eq!(parts[1].net, 51u64);
}
