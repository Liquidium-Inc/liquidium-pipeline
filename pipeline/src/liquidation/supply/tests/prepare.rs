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
fn frozen_pools_reject_manual_operations_without_reserving_the_pool() {
    use crate::liquidation::supply_service::SupplyOperations;

    let mut op = operation(SupplyPhase::Queued);
    SupplyOperations::finish_preparation(&mut op, Err(PreparationError::Frozen)).unwrap();
    assert!(matches!(op.phase, SupplyPhase::Rejected { .. }));
    assert!(!op.reserves_pool());
}

#[test]
fn shared_ledgers_require_an_explicit_registered_pool_even_when_one_is_frozen() {
    use crate::liquidation::{funding_policy::FundingConfig, supply_service::refill::refill_routes};
    use liquidium_pipeline_core::types::protocol_types::LendingSupplyPool;
    let ledger = Principal::from_slice(&[11]);
    let other = Principal::from_slice(&[12]);
    let registered = [
        LendingSupplyPool {
            principal: pool(),
            asset_type: AssetType::CkAsset(ledger),
            frozen: false,
        },
        LendingSupplyPool {
            principal: Principal::from_slice(&[43]),
            asset_type: AssetType::CkAsset(ledger),
            frozen: true,
        },
        LendingSupplyPool {
            principal: Principal::from_slice(&[44]),
            asset_type: AssetType::CkAsset(other),
            frozen: false,
        },
    ];
    let auto = refill_routes(&registered, &Default::default());
    assert_eq!(auto.len(), 1);
    assert_eq!(auto[&other].principal, registered[2].principal);
    for dest in &registered {
        let config = FundingConfig::parse_refill_pools(&format!("{ledger}={}", dest.principal)).unwrap();
        let routes = refill_routes(&registered, &config);
        assert_eq!(
            routes.get(&ledger).map(|p| p.principal),
            (dest.principal != registered[2].principal).then_some(dest.principal)
        );
        assert_eq!(routes[&other].principal, registered[2].principal);
    }
    assert!(FundingConfig::parse_refill_pools(&format!("{ledger}={0},{ledger}={0}", pool())).is_err());
    assert!(FundingConfig::parse_refill_pools("invalid").is_err());
}
