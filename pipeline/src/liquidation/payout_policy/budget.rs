use std::collections::HashMap;

use super::{PayoutSelection, PayoutSelectionError};

use candid::{Nat, Principal};

#[cfg(test)]
use crate::liquidation::share_position_adapter::SharePositions;

/// Keeps free collateral liquidity and token reservations for one strategy pass.
#[derive(Default)]
pub struct CollateralBudget {
    liquidity: HashMap<Principal, PoolLiquidity>,
}

/// Records a pool read; absent budget entries have not been read yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PoolLiquidity {
    Available { remaining: Nat },
    ReadFailed { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LiquidityBudgetError {
    #[error("pool liquidity has not been read")]
    NotRead,
    #[error("pool liquidity read failed: {0}")]
    ReadFailed(String),
}

impl CollateralBudget {
    /// Starts a pass with known liquidity or a saved query failure for each pool.
    #[cfg(test)]
    pub fn new(liquidity: HashMap<Principal, PoolLiquidity>) -> Self {
        Self { liquidity }
    }

    /// Records a pool read without reserving any liquidity.
    pub(super) fn record(&mut self, pool: Principal, state: PoolLiquidity) {
        self.liquidity.insert(pool, state);
    }

    /// Reads each pool once through the same position adapter used by the TUI and withdrawals.
    #[cfg(test)]
    pub async fn read(positions: &dyn SharePositions, pools: &[Principal]) -> Self {
        let mut liquidity = HashMap::new();
        for pool in pools {
            if !liquidity.contains_key(pool) {
                let result = positions.available_liquidity(*pool).await;
                let state = match result {
                    Ok(remaining) => PoolLiquidity::Available { remaining },
                    Err(reason) => PoolLiquidity::ReadFailed { reason },
                };
                liquidity.insert(*pool, state);
            }
        }
        Self::new(liquidity)
    }

    /// Returns remaining liquidity or the reason it is unknown; a successful zero remains known.
    pub(crate) fn available(&self, pool: Principal) -> Result<&Nat, LiquidityBudgetError> {
        match self.liquidity.get(&pool) {
            Some(PoolLiquidity::Available { remaining }) => Ok(remaining),
            Some(PoolLiquidity::ReadFailed { reason }) => Err(LiquidityBudgetError::ReadFailed(reason.clone())),
            None => Err(LiquidityBudgetError::NotRead),
        }
    }

    /// Reserves gross token delivery only after the candidate's quote has been accepted for the pass.
    pub fn reserve(
        &mut self,
        pool: Principal,
        gross_after_rounding: &Nat,
        payout: PayoutSelection,
    ) -> Result<(), PayoutSelectionError> {
        if matches!(payout, PayoutSelection::Shares { .. }) || *gross_after_rounding == 0u8 {
            return Ok(());
        }
        let available = match self.liquidity.get_mut(&pool) {
            Some(PoolLiquidity::Available { remaining }) => remaining,
            Some(PoolLiquidity::ReadFailed { reason }) => {
                return Err(PayoutSelectionError::Unavailable {
                    pool,
                    reason: LiquidityBudgetError::ReadFailed(reason.clone()),
                });
            }
            None => {
                return Err(PayoutSelectionError::Unavailable {
                    pool,
                    reason: LiquidityBudgetError::NotRead,
                });
            }
        };
        if *available < *gross_after_rounding {
            return Err(PayoutSelectionError::BudgetChanged);
        }
        *available -= gross_after_rounding.clone();
        Ok(())
    }
}
