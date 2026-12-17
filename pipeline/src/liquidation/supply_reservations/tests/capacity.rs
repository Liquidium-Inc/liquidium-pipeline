use candid::{Nat, Principal};
use liquidium_pipeline_core::ray_math::RAY;

use super::super::{ShareClaim, SupplyCapacity, SupplyPositionKey, SupplyReservationError};
use crate::liquidation::share_position_adapter::SharePosition;

fn key(profile: u8, pool: u8) -> SupplyPositionKey {
    SupplyPositionKey {
        profile: Principal::self_authenticating([profile]),
        pool: Principal::self_authenticating([pool]),
    }
}

fn position(shares: impl Into<Nat>, lending_index: Option<u128>) -> SharePosition {
    SharePosition {
        ledger: Principal::self_authenticating([3]),
        native: Nat::from(0u8),
        shares: shares.into(),
        lending_index: lending_index.map(Nat::from),
    }
}

fn capacity(shares: u32, ceiling: u32, index: Option<u128>, claims: &[ShareClaim]) -> SupplyCapacity {
    SupplyCapacity::from_position(key(1, 2), &position(shares, index), &Nat::from(ceiling), claims)
        .expect("valid capacity")
}

fn offer(capacity: &SupplyCapacity, amount: u32) -> Result<Nat, SupplyReservationError> {
    capacity.shares_for_offer(&Nat::from(amount))
}

#[test]
fn reserves_the_full_offer_with_lending_ceiling_rounding() {
    let capacity = capacity(3, 3, Some(3 * RAY), &[]);

    assert_eq!(offer(&capacity, 1), Ok(Nat::from(1u8)));
    assert_eq!(offer(&capacity, 6), Ok(Nat::from(2u8)));
    assert_eq!(offer(&capacity, 7), Ok(Nat::from(3u8)));
    assert_eq!(offer(&capacity, 9), Ok(Nat::from(3u8)));
    assert_eq!(
        offer(&capacity, 10),
        Err(SupplyReservationError::InsufficientShares {
            required: 4u8.into(),
            available: 3u8.into()
        })
    );
}

#[test]
fn distinguishes_missing_and_zero_index() {
    let zero_index = capacity(10, 10, Some(0), &[]);
    let missing_index = capacity(10, 10, None, &[]);

    assert_eq!(offer(&zero_index, 7), Ok(Nat::from(7u8)));
    assert_eq!(
        offer(&missing_index, 7),
        Err(SupplyReservationError::MissingLendingIndex)
    );
    assert_eq!(offer(&zero_index, 0), Err(SupplyReservationError::ZeroOffer));
}

#[test]
fn rounds_offers_larger_than_u128_without_narrowing() {
    let large = Nat::from(u128::MAX) + 1u8;
    let capacity = SupplyCapacity::from_position(key(1, 2), &position(large.clone(), Some(2 * RAY)), &large, &[])
        .expect("valid capacity");

    assert_eq!(capacity.shares_for_offer(&(large.clone() + 1u8)), Ok(large / 2u8 + 1u8));
}

#[test]
fn deducts_each_active_funding_claim_once() {
    let position = key(1, 2);
    let claims = [
        ShareClaim {
            position,
            shares: 30u8.into(),
        },
        ShareClaim {
            position,
            shares: 20u8.into(),
        },
        ShareClaim {
            position,
            shares: 5u8.into(),
        },
    ];
    let capacity = capacity(100, 100, Some(RAY), &claims);

    assert_eq!(offer(&capacity, 45), Ok(Nat::from(45u8)));
    assert_eq!(
        offer(&capacity, 46),
        Err(SupplyReservationError::InsufficientShares {
            required: 46u8.into(),
            available: 45u8.into()
        })
    );
}

#[test]
fn isolates_other_profiles_and_pools() {
    let claims = [
        ShareClaim {
            position: key(4, 2),
            shares: 100u8.into(),
        },
        ShareClaim {
            position: key(1, 5),
            shares: 100u8.into(),
        },
    ];
    let capacity = capacity(15, 15, Some(RAY), &claims);

    assert_eq!(offer(&capacity, 15), Ok(Nat::from(15u8)));
}

#[test]
fn stale_position_read_cannot_restore_shares_after_a_partial_burn() {
    let position = key(1, 2);
    let remaining_claims = [
        ShareClaim {
            position,
            shares: 30u8.into(),
        },
        ShareClaim {
            position,
            shares: 20u8.into(),
        },
    ];
    let capacity = capacity(100, 70, Some(RAY), &remaining_claims);

    assert_eq!(offer(&capacity, 20), Ok(Nat::from(20u8)));
    assert_eq!(
        offer(&capacity, 21),
        Err(SupplyReservationError::InsufficientShares {
            required: 21u8.into(),
            available: 20u8.into()
        })
    );
}

#[test]
fn an_observation_that_already_reflects_a_claim_does_not_subtract_it_twice() {
    let claims = [ShareClaim {
        position: key(1, 2),
        shares: 20u8.into(),
    }];
    let capacity = capacity(80, 100, Some(RAY), &claims);
    assert_eq!(offer(&capacity, 80), Ok(Nat::from(80u8)));
    assert!(offer(&capacity, 81).is_err());

    let overcommitted = SupplyCapacity::from_position(key(1, 2), &position(100u32, Some(RAY)), &19u8.into(), &claims);
    assert_eq!(
        overcommitted.err(),
        Some(SupplyReservationError::SharesOvercommitted {
            committed: 20u8.into(),
            balance: 19u8.into()
        })
    );
}
