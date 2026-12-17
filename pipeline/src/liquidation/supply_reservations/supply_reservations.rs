use candid::{Nat, Principal};
use liquidium_pipeline_core::ray_math::RAY;
use thiserror::Error;

use crate::liquidation::share_position_adapter::SharePosition;

/// Rounds a native offer up to the number of shares required at a normalized lending index.
pub(crate) fn native_to_shares_ceil(native: &Nat, index: &Nat) -> Nat {
    (native.clone() * RAY + index.clone() - 1u8) / index.clone()
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SupplyPositionKey {
    pub profile: Principal,
    pub pool: Principal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShareClaim {
    pub position: SupplyPositionKey,
    pub shares: Nat,
}

#[derive(Debug, PartialEq, Eq, Error)]
pub(crate) enum SupplyReservationError {
    #[error("supply-funded offer must be greater than zero")]
    ZeroOffer,
    #[error("current lending index is unavailable")]
    MissingLendingIndex,
    #[error("{committed} committed supply shares exceed the balance of {balance} shares")]
    SharesOvercommitted { committed: Nat, balance: Nat },
    #[error("supply-funded offer requires {required} shares but only {available} are free")]
    InsufficientShares { required: Nat, available: Nat },
}

pub(crate) struct SupplyCapacity {
    available_shares: Nat,
    lending_index: Option<Nat>,
}

impl SupplyCapacity {
    pub(crate) fn available_shares(&self) -> &Nat {
        &self.available_shares
    }

    /// Computes free shares for one position, subtracting claims before capping by the observation.
    pub fn from_position(
        key: SupplyPositionKey,
        position: &SharePosition,
        durable_ceiling: &Nat,
        claims: &[ShareClaim],
    ) -> Result<Self, SupplyReservationError> {
        let balance = durable_ceiling;
        let mut committed = Nat::from(0u8);
        for claim in claims.iter().filter(|claim| claim.position == key) {
            committed += claim.shares.clone();
        }
        if &committed > balance {
            return Err(SupplyReservationError::SharesOvercommitted {
                committed,
                balance: balance.clone(),
            });
        }

        Ok(Self {
            available_shares: (balance.clone() - committed).min(position.shares.clone()),
            lending_index: position.normalized_lending_index(),
        })
    }

    /// Returns the shares to claim for the full native-unit offer if it fits this snapshot.
    pub fn shares_for_offer(&self, offered_native: &Nat) -> Result<Nat, SupplyReservationError> {
        if offered_native == &Nat::from(0u8) {
            return Err(SupplyReservationError::ZeroOffer);
        }
        let index = self
            .lending_index
            .as_ref()
            .ok_or(SupplyReservationError::MissingLendingIndex)?;
        let required = native_to_shares_ceil(offered_native, index);
        if required > self.available_shares {
            return Err(SupplyReservationError::InsufficientShares {
                required,
                available: self.available_shares.clone(),
            });
        }

        Ok(required)
    }
}
