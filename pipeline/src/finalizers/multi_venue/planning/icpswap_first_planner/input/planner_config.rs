//! The planner settings, their startup checks, and the startup notice for a waived oracle guard.
use super::{BPS_DENOMINATOR, IcpswapFirstPlannerError, ORACLE_GUARD_MIN_TEST_ALLOCATION_USD};

#[derive(Debug, Clone, PartialEq)]
pub struct IcpswapFirstPlannerConfig {
    pub max_price_impact_bps: f64,
    /// Highest total cost of an ICPSwap route over several pools, in bps.
    pub max_route_cost_bps: f64,
    pub max_search_iterations: u8,
    pub dust_fallback_max_price_impact_bps: f64,
    /// Highest price impact a CEX leg may carry while another CEX can take the
    /// rest. With one CEX enabled the ceiling does not apply.
    pub max_cex_price_impact_bps: f64,
    pub cex_min_exec_usd: f64,
    pub min_net_edge_bps: u32,
    /// Optional signed override for normal settlement after liquidation.
    pub settlement_min_net_edge_bps: Option<i32>,
    /// Reuse the bad-debt settlement floor for all new plans when enabled globally.
    pub buy_bad_debt: bool,
    /// Edge floor used when bad-debt mode is enabled or the row was bought as
    /// bad debt. Signed, because such a row repays more than the
    /// collateral is worth by construction: a non-negative floor can never be
    /// met and would leave the collateral stranded. `-10000` recycles it
    /// whatever the shortfall; the quote is still bounded by the oracle guard.
    pub bad_debt_min_net_edge_bps: i32,
    pub max_oracle_discount_bps: u32,
    /// How old a recorded price may be, in seconds, before the guard stops using
    /// it as a fallback for a live oracle read.
    pub oracle_snapshot_max_age_secs: i64,
    pub icpswap_test_allocation_usd: Option<f64>,
    /// Test-only fixed USD allocation for MEXC. Kraken takes the rest of the
    /// CEX side, or ICPSwap takes the rest when Kraken is not enabled.
    pub mexc_test_allocation_usd: Option<f64>,
    /// The most one Rift order may carry, in USD at the oracle price. A
    /// larger overflow takes this much on Rift and the rest goes on down the
    /// waterfall.
    pub rift_max_order_usd: f64,
    /// USD per trillion cycles, for side costs paid in cycles.
    pub cycles_usd_per_trillion: f64,
}

/// A settlement floor of `-BPS_DENOMINATOR` would accept any output at all, so
/// the valid range is open at the bottom and closed at the top.
pub(crate) fn is_valid_settlement_floor(bps: i32) -> bool {
    let limit = i32::try_from(BPS_DENOMINATOR).unwrap_or(i32::MAX);
    bps > -limit && bps <= limit
}

impl IcpswapFirstPlannerConfig {
    /// The edge floor a new plan is held to.
    ///
    /// Bad-debt mode, global or per row, permits bounded settlement losses even
    /// for a row that looked profitable at entry. Otherwise the signed
    /// settlement override applies, and without one the legacy unsigned floor.
    pub(crate) fn required_edge_bps(&self, row_bad_debt: bool) -> i32 {
        if self.buy_bad_debt || row_bad_debt {
            self.bad_debt_min_net_edge_bps
        } else {
            self.settlement_min_net_edge_bps
                .unwrap_or_else(|| i32::try_from(self.min_net_edge_bps).unwrap_or(i32::MAX))
        }
    }

    // Rejects configuration that could make allocation ambiguous or unsafe.
    pub(super) fn validate(&self) -> Result<(), IcpswapFirstPlannerError> {
        if !self.max_price_impact_bps.is_finite() || self.max_price_impact_bps <= 0.0 {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "maximum ICPSwap price impact must be finite and positive".to_string(),
            ));
        }
        if !self.max_route_cost_bps.is_finite()
            || self.max_route_cost_bps < self.max_price_impact_bps
            || self.max_route_cost_bps > f64::from(BPS_DENOMINATOR)
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "maximum ICPSwap route cost must be between {:.2} and {} bps",
                self.max_price_impact_bps, BPS_DENOMINATOR
            )));
        }
        if self.max_search_iterations == 0 {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "max search iterations must be positive".to_string(),
            ));
        }
        if !self.dust_fallback_max_price_impact_bps.is_finite()
            || self.dust_fallback_max_price_impact_bps < self.max_price_impact_bps
            || self.dust_fallback_max_price_impact_bps > f64::from(BPS_DENOMINATOR)
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "dust fallback ICPSwap impact must be between {:.2} and {} bps",
                self.max_price_impact_bps, BPS_DENOMINATOR
            )));
        }
        if !self.max_cex_price_impact_bps.is_finite()
            || self.max_cex_price_impact_bps < 0.0
            || self.max_cex_price_impact_bps > f64::from(BPS_DENOMINATOR)
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "maximum CEX price impact must be between 0 and {} bps",
                BPS_DENOMINATOR
            )));
        }
        if !self.cex_min_exec_usd.is_finite() || self.cex_min_exec_usd < 0.0 {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "CEX minimum execution USD must be finite and non-negative".to_string(),
            ));
        }
        if self.min_net_edge_bps > BPS_DENOMINATOR {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "minimum net edge {} bps exceeds {} bps",
                self.min_net_edge_bps, BPS_DENOMINATOR
            )));
        }
        let bps_limit = i32::try_from(BPS_DENOMINATOR).unwrap_or(i32::MAX);
        if self.settlement_min_net_edge_bps.is_some_and(|bps| !is_valid_settlement_floor(bps)) {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "settlement minimum net edge must be greater than -{bps_limit} and at most {bps_limit} bps"
            )));
        }
        if self.bad_debt_min_net_edge_bps > bps_limit || self.bad_debt_min_net_edge_bps < -bps_limit {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "bad-debt minimum net edge {} bps must stay within ±{} bps",
                self.bad_debt_min_net_edge_bps, BPS_DENOMINATOR
            )));
        }
        // A discount of exactly BPS_DENOMINATOR permits any output at all, which
        // silently disables the guard rather than loosening it.
        if self.max_oracle_discount_bps >= BPS_DENOMINATOR {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "maximum oracle discount {} bps must stay below {} bps",
                self.max_oracle_discount_bps, BPS_DENOMINATOR
            )));
        }
        // A venue's reported price impact already includes its pool fee, because
        // impact is measured against a fee-free pool spot. The oracle guard sees
        // that same shortfall plus the input ledger fees and the pool-versus-
        // oracle basis, so its limit has to sit above the impact caps or it would
        // reject the quotes those caps deliberately allow.
        for (cap_name, cap_bps) in [
            ("dust fallback", self.dust_fallback_max_price_impact_bps),
            ("CEX", self.max_cex_price_impact_bps),
            ("ICPSwap route", self.max_route_cost_bps),
        ] {
            if f64::from(self.max_oracle_discount_bps) <= cap_bps {
                return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                    "maximum oracle discount {} bps must exceed the {cap_bps:.2} bps {cap_name} impact cap",
                    self.max_oracle_discount_bps
                )));
            }
        }
        if !self.cycles_usd_per_trillion.is_finite() || self.cycles_usd_per_trillion <= 0.0 {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "cycles price must be finite and positive".to_string(),
            ));
        }
        if self.oracle_snapshot_max_age_secs < 0 {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "oracle snapshot max age must not be negative".to_string(),
            ));
        }
        if let Some(value) = self.icpswap_test_allocation_usd
            && (!value.is_finite() || value <= 0.0)
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "test ICPSwap allocation USD must be finite and positive".to_string(),
            ));
        }
        if let Some(value) = self.mexc_test_allocation_usd
            && (!value.is_finite() || value <= 0.0)
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "test MEXC allocation USD must be finite and positive".to_string(),
            ));
        }
        Ok(())
    }
}

/// Startup notice that a configured test allocation has switched the oracle
/// quote guard off for that leg. Loud on purpose: it is a live routing setting,
/// not a test-harness flag, so it can reach production unnoticed.
pub(in crate::finalizers::multi_venue) fn oracle_guard_waiver_banner(target_usd: f64) -> String {
    let rule = "=".repeat(66);
    format!(
        "\n{rule}\n\
         ⚠️  ORACLE QUOTE GUARD DISABLED FOR THE ICPSWAP TEST LEG  ⚠️\n\
         {rule}\n\
         ICPSWAP_TEST_ALLOCATION_USD=${target_usd:.2} is below the \
         ${ORACLE_GUARD_MIN_TEST_ALLOCATION_USD:.2} minimum, so that leg's\n\
         quote is NOT priced against the oracle on any liquidation. At this size\n\
         its fixed ledger fees are a larger share of the leg than the whole\n\
         discount budget, so the check cannot say anything about the price.\n\
         The overflow remainder is still checked. Raise the allocation to \
         ${ORACLE_GUARD_MIN_TEST_ALLOCATION_USD:.2} or\n\
         clear ICPSWAP_TEST_ALLOCATION_USD to price every leg again.\n\
         {rule}"
    )
}
