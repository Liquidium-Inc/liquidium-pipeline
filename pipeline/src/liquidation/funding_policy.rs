//! Selects liquidation funding and collateral payout using native-unit budgets.

#[path = "funding_policy/budget.rs"]
mod budget;
#[path = "funding_policy/config.rs"]
mod config;
#[path = "funding_policy/eligibility.rs"]
mod eligibility;
#[path = "funding_policy/main_funds.rs"]
mod main_funds;
#[cfg(test)]
pub(crate) use main_funds::unverified_amount;
pub(crate) use main_funds::{MainFunds, read_main};

pub use budget::{FundingBudget, FundingCandidate, SelectedFunding};
pub use config::{FundingConfig, FundingSource};
pub use eligibility::{
    FundingReservations, LiveSupplyEligibility, SupplyBlock, SupplyEligibility, SupplyEligibilityReader,
    read_supply_eligibility,
};
#[cfg(test)]
use {
    budget::{FundingSelection, FundingSelectionError},
    config::FundingConfigError,
};

#[cfg(test)]
#[path = "funding_policy/tests/mod.rs"]
mod tests;
