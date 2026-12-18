use super::{Incoming, Provisional};

fn swap(opening: u64, expected: Option<u64>) -> Provisional {
    Provisional {
        opening: opening.into(),
        expected: expected.map(Into::into),
        started: 1,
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
