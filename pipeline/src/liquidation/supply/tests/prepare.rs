use super::*;
use crate::liquidation::supply_service::prepare::{PreparationError, requested_amount};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;

fn token() -> ChainToken {
    ChainToken::Icp {
        ledger: pool(),
        symbol: "TEST".into(),
        decimals: 2,
        fee: Nat::from(1u8),
    }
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
fn frozen_pools_defer_preparation_and_release_unsent_transfers() {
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
        parts: Vec::new(),
        proceeds: DebtProceeds {
            pool: pool(),
            profile: pool(),
            owner: op.owner,
            token: token(),
            received: 100u8.into(),
        },
    });
    op.request.action = SupplyAction::Deposit {
        source: SupplyWallet::Resupply,
    };
    SupplyOperations::finish_preparation(&mut op, frozen()).unwrap();
    assert!(matches!(op.phase, SupplyPhase::Queued));
    assert!(op.can_advance());
    assert!(!op.review_due());
    op.phase = funding();
    op.review_started_at = Some(0);
    SupplyOperations::finish_preparation(&mut op, Ok(())).unwrap();
    assert!(!op.review_due());
    SupplyOperations::finish_preparation(&mut op, frozen()).unwrap();
    assert!(matches!(op.phase, SupplyPhase::Rejected { .. }));
    assert!(!op.reserves_pool());
    assert_eq!(op.created_at, 0);
    assert!(SupplyOperations::finish_preparation(&mut op, Err(PreparationError::Pending("offline".into()))).is_err());
}

#[test]
fn only_a_matching_refill_can_use_resupply() {
    use crate::persistance::resupply::{DebtProceeds, ResupplyDeposit};
    let mut op = operation(SupplyPhase::Queued);
    let resupply = candid::Principal::from_slice(&[21]);
    op.request.action = SupplyAction::Deposit {
        source: SupplyWallet::Resupply,
    };
    assert!(!op.valid_refill_source(resupply));
    op.resupply = Some(ResupplyDeposit {
        parts: Vec::new(),
        proceeds: DebtProceeds {
            pool: op.request.pool,
            profile: pool(),
            owner: resupply,
            token: token(),
            received: 100u8.into(),
        },
    });
    assert!(op.valid_refill_source(resupply));
    assert!(!op.valid_refill_source(op.owner));
    op.request.action = SupplyAction::Deposit {
        source: SupplyWallet::Main,
    };
    assert!(!op.valid_refill_source(resupply));
}
