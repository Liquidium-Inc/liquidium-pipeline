use super::*;
use crate::liquidation::{share_position_adapter::PayoutQuery, supply_service::withdraw::matches_operator_payout};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{LedgerParty, LedgerTransfer};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;

fn payout() -> (PayoutQuery, LedgerTransfer) {
    let owner = Principal::from_slice(&[1]);
    let query = PayoutQuery {
        token: ChainToken::Icp {
            ledger: Principal::from_slice(&[2]),
            symbol: "ICP".into(),
            decimals: 8,
            fee: Nat::from(1u8),
        },
        pool: pool(),
        destination: owner,
        outflow_id: "withdraw_7".into(),
        after_index: 41,
        min_amount: Nat::from(97u8),
        max_amount: Nat::from(100u8),
    };
    let transfer = LedgerTransfer {
        index: 42,
        from: LedgerParty::Account(Account {
            owner: pool(),
            subaccount: Some([7; 32]),
        }),
        to: LedgerParty::Account(owner.into()),
        amount: Nat::from(99u8),
        memo: Some(b"withdraw_7".to_vec()),
        timestamp_nanos: None,
    };
    (query, transfer)
}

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

#[test]
fn operator_can_confirm_a_recovery_memo_but_only_for_the_identified_payout_block() {
    let (query, mut transfer) = payout();
    transfer.from = LedgerParty::AccountId("legacy pool subaccount".into());
    transfer.memo = Some(b"stuck_profile".to_vec());
    assert!(matches_operator_payout(&query, &transfer, 42));
    assert!(!matches_operator_payout(&query, &transfer, 43));
    let mut unrelated = transfer.clone();
    unrelated.from = LedgerParty::Account(Principal::anonymous().into());
    assert!(!matches_operator_payout(&query, &unrelated, 42));
    transfer.to = LedgerParty::Account(pool().into());
    assert!(!matches_operator_payout(&query, &transfer, 42));
}
