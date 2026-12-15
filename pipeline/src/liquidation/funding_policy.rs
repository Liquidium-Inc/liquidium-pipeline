//! Selects liquidation funding and collateral payout using native-unit budgets.

#[path = "funding_policy/budget.rs"]
mod budget;
#[path = "funding_policy/config.rs"]
mod config;
#[path = "funding_policy/eligibility.rs"]
mod eligibility;

pub use budget::{FundingBudget, FundingCandidate, FundingSelection, FundingSelectionError, SelectedFunding};
pub use config::{FundingConfig, FundingConfigError, FundingSource};
pub use eligibility::{FundingReservations, SupplyBlock, SupplyEligibility, read_supply_eligibility};

#[cfg(test)]
#[path = "funding_policy/tests/mod.rs"]
mod tests;
