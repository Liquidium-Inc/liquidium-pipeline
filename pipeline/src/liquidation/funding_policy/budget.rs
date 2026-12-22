use candid::{Nat, Principal};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use liquidium_pipeline_core::{
    ray_math::RAY,
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
};

use super::{FundingConfig, FundingSource, SupplyBlock, SupplyEligibility};
use crate::liquidation::supply_reservations::native_to_shares_ceil;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SelectedFunding {
    #[default]
    Wallet,
    Supply { profile: Principal },
}

impl SelectedFunding {
    /// Returns the funding profile for supply payout or the verified wallet profile for wallet payout.
    pub fn payout_profile(self, wallet_profile: Option<Principal>) -> Option<Principal> {
        match self {
            Self::Wallet => wallet_profile,
            Self::Supply { profile } => Some(profile),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FundingCandidate {
    pub borrower: Principal,
    pub debt_pool: Principal,
    pub debt_asset: ChainToken,
    pub target: Nat,
    pub wallet_fee_budget: Nat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FundingSelection {
    pub funding: SelectedFunding,
    pub repayment: ChainTokenAmount,
    pub partial: bool,
    pub funding_fee: Nat,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FundingSelectionError {
    #[error("repayment target must be positive")]
    InvalidTarget,
    #[error("liquidation funding requires an ICP debt ledger")]
    UnsupportedAsset,
    #[error("no configured funding source can make a positive repayment; supply: {supply:?}")]
    Insufficient { supply: Option<SupplyBlock> },
    #[error("the funding budget changed; rebuild the candidate quote")]
    BudgetChanged,
}

pub struct FundingBudget {
    config: FundingConfig,
    wallet: HashMap<Principal, Nat>,
    supply: SupplyEligibility,
}

impl FundingBudget {
    /// Starts one planning pass with wallet amounts keyed by ledger and supply keyed by pool.
    pub fn new(config: FundingConfig, wallet: HashMap<Principal, Nat>, supply: SupplyEligibility) -> Self {
        Self { config, wallet, supply }
    }

    /// Chooses full-target funding first and marks smaller offers for collateral and profit requoting.
    pub fn select(&self, candidate: &FundingCandidate) -> Result<FundingSelection, FundingSelectionError> {
        self.select_from(candidate, None)
    }

    /// Requotes the wallet alone when the supply quote could not be completed.
    pub(crate) fn wallet_fallback(
        &self,
        candidate: &FundingCandidate,
    ) -> Result<FundingSelection, FundingSelectionError> {
        self.select_from(candidate, Some(FundingSource::Wallet))
    }

    fn select_from(
        &self,
        candidate: &FundingCandidate,
        only: Option<FundingSource>,
    ) -> Result<FundingSelection, FundingSelectionError> {
        if candidate.target == 0u8 {
            return Err(FundingSelectionError::InvalidTarget);
        }
        let ledger = debt_ledger(candidate)?;
        let mut supply_block = None;
        for full_target in [true, false] {
            for source in self.config.preference() {
                if only.is_some_and(|required| required != *source) {
                    continue;
                }
                let (funding, available, fee) = match source {
                    FundingSource::Wallet => {
                        let balance = self.wallet.get(&ledger).cloned().unwrap_or_default();
                        let available = crate::utils::nat_saturating_sub(&balance, &candidate.wallet_fee_budget);
                        (SelectedFunding::Wallet, available, candidate.wallet_fee_budget.clone())
                    }
                    FundingSource::Supply => match self.supply_capacity(candidate, ledger) {
                        Ok((profile, capacity)) => {
                            // Charges both refill fees to profit without reducing the available repayment.
                            (
                                SelectedFunding::Supply { profile },
                                capacity,
                                candidate.debt_asset.fee() * 2u8,
                            )
                        }
                        Err(reason) => {
                            supply_block = Some(reason);
                            continue;
                        }
                    },
                };
                if full_target && available < candidate.target {
                    continue;
                }
                let repayment = candidate.target.clone().min(available);
                if repayment == 0u8 {
                    continue;
                }
                return Ok(FundingSelection {
                    funding,
                    partial: repayment < candidate.target,
                    repayment: ChainTokenAmount::from_raw(candidate.debt_asset.clone(), repayment),
                    funding_fee: fee,
                });
            }
        }
        Err(FundingSelectionError::Insufficient { supply: supply_block })
    }

    /// Reserves only a finalized quote and rejects stale selections before changing either budget.
    pub fn reserve(
        &mut self,
        candidate: &FundingCandidate,
        selection: &FundingSelection,
    ) -> Result<(), FundingSelectionError> {
        // Rechecks the quoted source so a failed supply quote cannot displace its wallet fallback.
        let current = match selection.funding {
            SelectedFunding::Wallet => self.wallet_fallback(candidate)?,
            SelectedFunding::Supply { .. } => self.select(candidate)?,
        };
        if current != *selection {
            return Err(FundingSelectionError::BudgetChanged);
        }
        let ledger = debt_ledger(candidate)?;
        match selection.funding {
            SelectedFunding::Wallet => {
                let balance = self
                    .wallet
                    .get_mut(&ledger)
                    .ok_or(FundingSelectionError::BudgetChanged)?;
                *balance = balance.clone() - selection.repayment.value.clone() - selection.funding_fee.clone();
            }
            SelectedFunding::Supply { .. } => {
                let balance = self
                    .supply
                    .pools
                    .get_mut(&candidate.debt_pool)
                    .and_then(|balance| balance.as_mut().ok())
                    .ok_or(FundingSelectionError::BudgetChanged)?;
                // Rounds shares up exactly as the canister does, reserving the full submitted offer.
                let index = balance
                    .normalized_lending_index()
                    .ok_or(FundingSelectionError::BudgetChanged)?;
                let shares = native_to_shares_ceil(&selection.repayment.value, &index);
                if shares > balance.shares {
                    return Err(FundingSelectionError::BudgetChanged);
                }
                balance.shares -= shares;
                let native_left = crate::utils::nat_saturating_sub(&balance.native, &selection.repayment.value);
                let shares_left = balance.shares.clone() * index / Nat::from(RAY);
                balance.native = native_left.min(shares_left);
            }
        }
        Ok(())
    }

    fn supply_capacity(
        &self,
        candidate: &FundingCandidate,
        ledger: Principal,
    ) -> Result<(Principal, Nat), SupplyBlock> {
        let profile = self.supply.profile.clone()?;
        if let Some(expected) = self.config.expected_profile
            && expected != profile
        {
            return Err(SupplyBlock::ProfileMismatch {
                expected,
                actual: profile,
            });
        }
        if profile == candidate.borrower {
            return Err(SupplyBlock::SelfLiquidation);
        }
        let balance = self
            .supply
            .pools
            .get(&candidate.debt_pool)
            .ok_or(SupplyBlock::PoolMissing)?
            .as_ref()
            .map_err(Clone::clone)?;
        if balance.ledger != ledger {
            return Err(SupplyBlock::LedgerMismatch);
        }
        if balance.shares == 0u8 {
            return Err(SupplyBlock::NoShares);
        }
        let index = balance
            .normalized_lending_index()
            .ok_or(SupplyBlock::MissingLendingIndex)?;
        let share_value = balance.shares.clone() * index / Nat::from(RAY);
        Ok((profile, balance.native.clone().min(share_value)))
    }
}

fn debt_ledger(candidate: &FundingCandidate) -> Result<Principal, FundingSelectionError> {
    match candidate.debt_asset {
        ChainToken::Icp { ledger, .. } => Ok(ledger),
        _ => Err(FundingSelectionError::UnsupportedAsset),
    }
}
