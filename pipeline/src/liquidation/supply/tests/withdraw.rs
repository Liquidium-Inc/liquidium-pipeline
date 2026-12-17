use super::*;

#[test]
fn an_expired_withdrawal_stays_unresolved_without_its_own_receipt() {
    let mut op = operation(SupplyPhase::Withdrawing {
        profile: pool(),
        amount: Nat::from(100u64),
        expiry: 1000,
        after_index: 42,
    });
    op.review_expired_withdrawal(1119);
    assert!(matches!(op.phase, SupplyPhase::Withdrawing { .. }));
    op.review_expired_withdrawal(1121);
    assert!(matches!(op.phase, SupplyPhase::NeedsReview { .. }));
    assert!(op.active());
}
