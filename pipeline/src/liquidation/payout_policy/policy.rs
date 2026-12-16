//! Decides whether a liquidation takes the seized collateral as supply shares.
use std::sync::Arc;

use candid::{Nat, Principal};
use serde::{Deserialize, Serialize};

use crate::liquidation::{funding_policy::SelectedFunding, liquidation_math::BPS_ONE};
use crate::liquidation::share_position_adapter::SharePositions;

use super::{CollateralBudget, LiquidityBudgetError, PoolLiquidity};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PayoutSelection {
    Tokens,
    Shares { profile: Principal },
}

impl PayoutSelection {
    /// Returns the exact share receiver to persist in the liquidation request.
    pub fn share_receiver(self) -> Option<Principal> {
        match self {
            Self::Tokens => None,
            Self::Shares { profile } => Some(profile),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PayoutSelectionError {
    #[error("collateral liquidity is unavailable for pool {pool}: {reason}")]
    Unavailable {
        pool: Principal,
        reason: LiquidityBudgetError,
    },
    #[error("collateral pool has insufficient liquidity for token payout")]
    InsufficientLiquidity,
    #[error("collateral shares require the verified authorized profile")]
    MissingProfile,
    #[error("collateral liquidity margin must be 0 to 10000 basis points")]
    InvalidMargin,
    #[error("the collateral budget changed; rebuild the candidate quote")]
    BudgetChanged,
}

impl CollateralBudget {
    /// Selects token payout or explicitly names the authorized profile when automatic share payout is needed.
    pub fn select(
        &self,
        pool: Principal,
        gross_after_rounding: &Nat,
        shares_enabled: bool,
        margin_bps: u32,
        authorized_profile: Option<Principal>,
    ) -> Result<PayoutSelection, PayoutSelectionError> {
        if margin_bps > 10_000 {
            return Err(PayoutSelectionError::InvalidMargin);
        }
        if *gross_after_rounding == 0u8 {
            return Ok(PayoutSelection::Tokens);
        }
        let available = self
            .available(pool)
            .map_err(|reason| PayoutSelectionError::Unavailable { pool, reason })?;
        if shares_enabled && pool_cannot_pay(available, gross_after_rounding, margin_bps) {
            let profile = authorized_profile.ok_or(PayoutSelectionError::MissingProfile)?;
            return Ok(PayoutSelection::Shares { profile });
        }
        if available < gross_after_rounding {
            return Err(PayoutSelectionError::InsufficientLiquidity);
        }
        Ok(PayoutSelection::Tokens)
    }
}

/// True when `available` is below `expected_seized` plus the margin, for example 104 against 100 with a 5% margin.
pub fn pool_cannot_pay(available: &Nat, expected_seized: &Nat, margin_bps: u32) -> bool {
    available.clone() * Nat::from(BPS_ONE) < expected_seized.clone() * Nat::from(BPS_ONE + u64::from(margin_bps))
}

/// Asks for shares when the pool's free liquidity does not cover the seized collateral plus a margin.
pub struct LiquidityPayoutPolicy {
    positions: Arc<dyn SharePositions>,
    margin_bps: u32,
}

impl LiquidityPayoutPolicy {
    pub fn new(positions: Arc<dyn SharePositions>, margin_bps: u32) -> Self {
        Self { positions, margin_bps }
    }

    /// Returns the checked payout, or leaves the wallet token payout unbudgeted when liquidity is unknown.
    pub(crate) async fn select_for_funding(
        &self,
        budget: &mut CollateralBudget,
        pool: Principal,
        seized: &Nat,
        share_receiver: Option<Principal>,
        funding: SelectedFunding,
    ) -> Result<Option<PayoutSelection>, PayoutSelectionError> {
        if *seized == 0u8 || (funding == SelectedFunding::Wallet && share_receiver.is_none()) {
            return Ok(None);
        }
        match self.select_mode(budget, pool, seized, share_receiver).await {
            Ok(selection) => Ok(Some(selection)),
            Err(PayoutSelectionError::Unavailable { reason, .. }) if funding == SelectedFunding::Wallet => {
                tracing::warn!(%pool, "share payout check skipped: {reason}");
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn rounded_collateral(
        &self,
        borrower: Principal,
        pool: Principal,
        ledger: Principal,
        seized: &Nat,
    ) -> Result<Nat, String> {
        if *seized == 0u8 {
            return Ok(seized.clone());
        }
        self.positions
            .position(borrower, pool, ledger)
            .await?
            .rounded_collateral(seized)
            .ok_or_else(|| format!("collateral lending index for {pool} is unavailable"))
    }

    /// Reads pool liquidity when needed and selects an explicit payout without reserving it.
    #[cfg(test)]
    pub async fn select(
        &self,
        budget: &mut CollateralBudget,
        pool: Principal,
        expected_seized: &Nat,
        profile: Principal,
    ) -> Result<PayoutSelection, PayoutSelectionError> {
        self.select_mode(budget, pool, expected_seized, Some(profile)).await
    }

    /// Allows share payouts when a verified receiver is supplied.
    pub async fn select_mode(
        &self,
        budget: &mut CollateralBudget,
        pool: Principal,
        expected_seized: &Nat,
        profile: Option<Principal>,
    ) -> Result<PayoutSelection, PayoutSelectionError> {
        if *expected_seized != 0u8 && budget.available(pool).is_err() {
            let result = self.positions.available_liquidity(pool).await;
            let state = match result {
                Ok(remaining) => PoolLiquidity::Available { remaining },
                Err(reason) => PoolLiquidity::ReadFailed { reason },
            };
            budget.record(pool, state);
        }
        budget.select(pool, expected_seized, profile.is_some(), self.margin_bps, profile)
    }
}
