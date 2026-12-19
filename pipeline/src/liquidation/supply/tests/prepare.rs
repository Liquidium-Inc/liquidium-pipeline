use super::*;
use crate::liquidation::supply_service::prepare::{PreparationError, check_deposit_asset, requested_amount};

#[test]
fn deposits_require_the_original_ledger_even_for_the_same_symbol() {
    let request = request();
    check_deposit_asset(&request.action, &token()).unwrap();
    let mut different = token();
    if let ChainToken::Icp { ledger, .. } = &mut different {
        *ledger = Principal::from_slice(&[99]);
    }
    assert!(matches!(
        check_deposit_asset(&request.action, &different),
        Err(PreparationError::Rejected(_))
    ));
    let legacy: SupplyAction = serde_json::from_str(r#"{"Deposit":{"source":"Main"}}"#).unwrap();
    assert!(matches!(
        check_deposit_asset(&legacy, &token()),
        Err(PreparationError::Rejected(_))
    ));
    check_deposit_asset(&SupplyAction::Withdraw, &token()).unwrap();
}

#[test]
fn all_uses_the_callers_available_native_amount() {
    for available in [0u64, 1, 123, u64::MAX] {
        let amount = requested_amount(token(), " ALL ", Nat::from(available)).unwrap();
        assert_eq!(amount.value, Nat::from(available));
    }
}

#[test]
fn an_exact_amount_keeps_the_tokens_decimals_and_does_not_use_available() {
    let amount = requested_amount(token(), "1.25", Nat::from(900u64)).unwrap();
    assert_eq!(amount.value, Nat::from(125u64));
}

#[test]
fn an_invalid_amount_is_rejected_instead_of_left_pending() {
    for text in ["", "not an amount", "-1"] {
        assert!(matches!(
            requested_amount(token(), text, Nat::from(100u64)),
            Err(PreparationError::Rejected(_))
        ));
    }
}

#[test]
fn frozen_pools_leave_old_refills_queued_and_reject_manual_requests() {
    use crate::liquidation::supply_service::SupplyOperations;
    use crate::persistance::resupply::{DebtProceeds, ResupplyDeposit};

    let mut op = operation(SupplyPhase::Queued);
    op.created_at = 0;
    assert!(op.review_due());
    let frozen = || Err(PreparationError::Frozen);
    SupplyOperations::finish_preparation(&mut op, frozen()).unwrap();
    assert!(matches!(op.phase, SupplyPhase::Rejected { .. }));

    op.phase = SupplyPhase::Queued;
    op.resupply = Some(ResupplyDeposit {
        liquidation_id: "1".into(),
        proceeds: DebtProceeds {
            pool: pool(),
            profile: pool(),
            owner: op.owner,
            token: token(),
            received: 100u8.into(),
        },
    });
    SupplyOperations::finish_preparation(&mut op, frozen()).unwrap();
    assert!(matches!(op.phase, SupplyPhase::Queued));
    assert!(op.can_advance());
    assert!(!op.review_due());
    op.phase = funding();
    op.review_started_at = Some(0);
    SupplyOperations::finish_preparation(&mut op, Ok(())).unwrap();
    assert!(!op.review_due());
    op.resupply_wallet_debit = Some(99u8.into());
    SupplyOperations::finish_preparation(&mut op, frozen()).unwrap();
    assert!(matches!(op.phase, SupplyPhase::Queued));
    assert!(op.resupply_wallet_debit.is_none());
    assert_eq!(op.created_at, 0);
    assert!(SupplyOperations::finish_preparation(&mut op, Err(PreparationError::Pending("offline".into()))).is_err());
}
