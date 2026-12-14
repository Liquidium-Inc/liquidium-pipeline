use super::*;

#[test]
fn an_unknown_withdrawal_is_never_retried_from_an_early_or_changed_position() {
    let mut op = operation(SupplyPhase::Withdrawing {
        profile: pool(),
        shares_before: Nat::from(500u64),
        amount: Nat::from(100u64),
        expiry: 1000,
        after_index: 42,
    });
    // Keeps an early read pending even when it still sees the original share count.
    op.observe_withdrawal(Nat::from(500u64), 1119);
    assert!(matches!(op.phase, SupplyPhase::Withdrawing { .. }));
    let mut unchanged = op.clone();
    // Releases only an unchanged position read after the expiry and clock margin.
    unchanged.observe_withdrawal(Nat::from(500u64), 1121);
    assert!(matches!(unchanged.phase, SupplyPhase::Rejected { .. }));
    // Reserves changed shares for review because the withdrawal may have executed.
    op.observe_withdrawal(Nat::from(400u64), 1121);
    assert!(matches!(op.phase, SupplyPhase::NeedsReview { .. }));
    assert!(op.active());
}
