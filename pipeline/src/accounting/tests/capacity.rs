use candid::{Nat, Principal};
use liquidium_pipeline_core::ray_math::RAY;

use super::super::{SupplyCapacity, SupplyReservationError};
use crate::liquidation::share_position_adapter::SharePosition;

fn position(shares: impl Into<Nat>, lending_index: Option<u128>) -> SharePosition {
    SharePosition {
        ledger: Principal::self_authenticating([3]),
        native: Nat::from(0u8),
        shares: shares.into(),
        lending_index: lending_index.map(Nat::from),
    }
}

fn capacity(shares: u32, reserved: u32, index: Option<u128>) -> SupplyCapacity {
    SupplyCapacity::from_position(&position(shares, index), &Nat::from(reserved))
}

fn offer(capacity: &SupplyCapacity, amount: u32) -> Result<Nat, SupplyReservationError> {
    capacity.shares_for_offer(&Nat::from(amount))
}

#[test]
fn reserves_the_full_offer_with_lending_ceiling_rounding() {
    let capacity = capacity(3, 0, Some(3 * RAY));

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
    let zero_index = capacity(10, 0, Some(0));
    let missing_index = capacity(10, 0, None);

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
    let capacity = SupplyCapacity::from_position(&position(large.clone(), Some(2 * RAY)), &0u8.into());

    assert_eq!(capacity.shares_for_offer(&(large.clone() + 1u8)), Ok(large / 2u8 + 1u8));
}

#[test]
fn outside_changes_never_release_a_pending_claim() {
    for (observed, free) in [(100, 60), (60, 20), (40, 0), (19, 0), (101, 61)] {
        let funds = capacity(observed, 40, Some(RAY));
        assert_eq!(funds.available_shares(), &Nat::from(free));
        assert!(offer(&funds, free + 1).is_err());
    }
}
