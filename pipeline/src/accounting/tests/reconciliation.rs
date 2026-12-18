use super::{
    Incoming, Provisional, SwapCheckpoint,
    wallet::{Debit, DebitId, DebitRead, Obligations},
};
use candid::Principal;

fn swap(opening: u64, expected: Option<u64>) -> Provisional {
    Provisional {
        opening: opening.into(),
        expected: expected.map(Into::into),
        started: 1,
        reflected: vec![],
    }
}

#[test]
fn an_expected_credit_never_reduces_the_opening_balance() {
    let incoming = Incoming {
        swaps: vec![("a".into(), swap(100, Some(50)))],
        ..Default::default()
    };
    for (balance, available) in [(70u64, 70u64), (100, 100), (149, 100), (150, 100), (170, 120)] {
        assert_eq!(incoming.before_debits(&balance.into(), &0u8.into()), available);
    }
}

#[test]
fn a_confirmed_refill_is_removed_before_protecting_other_incoming_funds() {
    let incoming = Incoming {
        swaps: vec![("a".into(), swap(100, None))],
        ..Default::default()
    };
    assert_eq!(incoming.before_debits(&150u64.into(), &50u64.into()), 100u64);
    assert_eq!(incoming.before_debits(&100u64.into(), &0u8.into()), 100u64);
}

#[test]
fn an_uncertain_drop_cannot_exempt_a_later_debit() {
    let debit = |id: &str| Debit {
        id: DebitId::Intent(id.into()),
        amount: 10u8.into(),
        before: Some(DebitRead {
            balance: 100u8.into(),
            settled: 1,
        }),
    };
    let mut checkpoint = SwapCheckpoint {
        owner: Principal::from_slice(&[1]),
        ledger: Principal::from_slice(&[2]),
        journal: Obligations {
            debits: vec![debit("one"), debit("two")],
            reserved: 0u8.into(),
            settled: 1,
            incoming: Incoming::default(),
        },
    };
    let opening = |checkpoint: &SwapCheckpoint, raw: u8| checkpoint.opening(&raw.into(), None);
    assert!(opening(&checkpoint, 90).reflected.is_empty());
    let mut matched = opening(&checkpoint, 80);
    for debit in &checkpoint.journal.debits {
        matched.spent(&debit.id, &debit.amount);
    }
    assert_eq!(matched.opening, 80u8);
    checkpoint.journal.settled += 1;
    assert!(opening(&checkpoint, 80).reflected.is_empty());
}
