use std::{cmp::max, sync::Arc};

use candid::Nat;
use liquidium_pipeline_core::tokens::{
    asset_id::AssetId, chain_token::ChainToken, chain_token_amount::ChainTokenAmount,
};
use liquidium_pipeline_core::types::side_cost::CYCLES_SYMBOL;
use num_traits::ToPrimitive;
use thiserror::Error;
use tracing::{debug, warn};

use crate::{
    finalizers::multi_venue::{MultiVenueAdapter, VenuePlanningContext, VenueRoutePreview},
    liquidation::{collateral_service::USD_QUOTE_CURRENCY, liquidation_math::oracle_implied_output},
    persistance::{
        MultiVenueAllocationReason, MultiVenueExecutionOutcome, MultiVenueExecutionPlan, MultiVenueExecutionState,
        PricedSideCost, VenueLegState,
    },
    price_oracle::price_oracle::PriceOracle,
    stages::executor::{ExecutionReceipt, ExecutionStatus},
    swappers::{
        icpswap::{identity::parse_liquidation_id, supports_pair},
        model::{SwapRequest, adverse_price_impact_bps},
    },
};

use super::{
    icpswap_first_planner_utils::{edge_bps, meets_minimum_edge, preview_to_leg, sum_leg_outputs, validate_preview},
    venue_registry::{VenuePreviewOutcome, VenueQuoteBook, VenueRegistry},
};

#[path = "icpswap_first_planner/cex_waterfall.rs"]
mod cex_waterfall;
use cex_waterfall::{OverflowMiss, cex_policy_order};

pub const ICPSWAP_FIRST_STRATEGY_ID: &str = "icpswap_first";
pub const ICPSWAP_VENUE_ID: &str = "icpswap";
pub const MEXC_VENUE_ID: &str = "mexc";
pub const KRAKEN_VENUE_ID: &str = "kraken";
pub const RIFT_VENUE_ID: &str = "rift";

pub(super) const BPS_DENOMINATOR: u32 = 10_000;
const RAY_PRICE_SCALE: f64 = 1e27;
/// Smallest forced ICPSwap test allocation the oracle quote guard is applied to,
/// in USD. See `oracle_guard_waived_for_test_leg`.
const ORACLE_GUARD_MIN_TEST_ALLOCATION_USD: f64 = 10.0;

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
    fn validate(&self) -> Result<(), IcpswapFirstPlannerError> {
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

#[derive(Debug, Clone, PartialEq)]
pub struct IcpswapFirstPlanInput {
    pub liquidation_id: String,
    pub total_pay: ChainTokenAmount,
    pub receive_asset: AssetId,
    pub debt_repaid: ChainTokenAmount,
    pub receive_address: Option<String>,
    pub max_execution_slippage_bps: Option<u32>,
    /// USD price of the pay asset, or `None` when the receipt carries no usable
    /// price. Absent must stay absent rather than collapse to `0.0`, because a
    /// zero price makes every notional look below the CEX minimum.
    pub pay_reference_price_usd: Option<f64>,
    /// Raw RAY oracle prices retained for exact, direction-neutral venue quote
    /// validation. Missing values are supported for legacy WAL receipts.
    pub pay_reference_price_ray: Option<Nat>,
    pub receive_reference_price_ray: Option<Nat>,
    /// Unix seconds when the prices above were recorded, or `None` when the
    /// receipt predates the field. Used to decide whether they are still fresh
    /// enough to bound a venue quote.
    pub reference_price_captured_at: Option<i64>,
    /// Whether this liquidation was bought as bad debt. Such a row repays more
    /// than the collateral is worth by design, so it is held to its own edge
    /// floor rather than the profitable-liquidation one.
    pub buy_bad_debt: bool,
    /// True when the bot held the collateral as supply shares and withdrew it later.
    /// Below its floor, such a row goes to the recovery account when every venue gave a price.
    pub held_as_shares: bool,
}

impl IcpswapFirstPlanInput {
    /// Builds planner input from confirmed liquidation results, using the
    /// collateral actually received rather than the estimated request amount.
    pub fn from_receipt(receipt: &ExecutionReceipt) -> Result<Self, IcpswapFirstPlannerError> {
        if !matches!(receipt.status, ExecutionStatus::Success) {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "receipt execution is not successful".to_string(),
            ));
        }
        let swap = receipt
            .request
            .swap_args
            .as_ref()
            .ok_or_else(|| IcpswapFirstPlannerError::InvalidInput("receipt has no swap request".to_string()))?;
        let liquidation = receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| IcpswapFirstPlannerError::InvalidInput("receipt has no liquidation result".to_string()))?;
        let total_pay = ChainTokenAmount::from_raw(
            receipt.request.collateral_asset.clone(),
            liquidation.amounts.collateral_received.clone(),
        );
        let debt_repaid = ChainTokenAmount::from_raw(
            receipt.request.debt_asset.clone(),
            liquidation.amounts.debt_repaid.clone(),
        );
        if swap.pay_asset != total_pay.token.asset_id() {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "swap pay asset does not match received collateral".to_string(),
            ));
        }
        let pay_reference_price_usd = reference_price_usd(&receipt.request.ref_price);
        let (pay_reference_price_ray, receive_reference_price_ray) = match (
            positive_price(&receipt.request.ref_price),
            positive_price(&receipt.request.debt_ref_price),
        ) {
            (Some(pay), Some(receive)) => (Some(pay), Some(receive)),
            _ => (None, None),
        };

        let input = Self {
            liquidation_id: liquidation.id.to_string(),
            total_pay,
            receive_asset: swap.receive_asset.clone(),
            debt_repaid,
            receive_address: swap.receive_address.clone(),
            max_execution_slippage_bps: swap.max_slippage_bps,
            pay_reference_price_usd,
            pay_reference_price_ray,
            receive_reference_price_ray,
            reference_price_captured_at: (receipt.request.ref_price_at > 0).then_some(receipt.request.ref_price_at),
            buy_bad_debt: receipt.request.liquidation.buy_bad_debt,
            held_as_shares: liquidation.collateral_share_receiver.is_some(),
        };
        input.validate()?;
        Ok(input)
    }

    // Verifies the amount and asset invariants required by every venue quote.
    pub(in crate::finalizers::multi_venue) fn validate(&self) -> Result<(), IcpswapFirstPlannerError> {
        // Shares the identity module's rule: a plan must never validate an ID
        // that would derive a different signing principal at execution time.
        parse_liquidation_id(&self.liquidation_id).map_err(IcpswapFirstPlannerError::InvalidInput)?;
        if self.total_pay.value == Nat::from(0u8) {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "total pay amount must be positive".to_string(),
            ));
        }
        if self.debt_repaid.value == Nat::from(0u8) {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "debt repaid amount must be positive".to_string(),
            ));
        }
        if self.debt_repaid.token.asset_id() != self.receive_asset {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "debt repaid token does not match receive asset".to_string(),
            ));
        }
        if let Some(price) = self.pay_reference_price_usd
            && (!price.is_finite() || price <= 0.0)
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "pay reference price must be finite and positive when present".to_string(),
            ));
        }
        if self.pay_reference_price_ray.is_some() != self.receive_reference_price_ray.is_some() {
            return Err(IcpswapFirstPlannerError::InvalidInput(
                "oracle pay and receive prices must either both be present or both be absent".to_string(),
            ));
        }
        Ok(())
    }

    pub(in crate::finalizers::multi_venue) fn planning_context(&self) -> VenuePlanningContext {
        VenuePlanningContext {
            liquidation_id: self.liquidation_id.clone(),
        }
    }

    // Produces an amount-scoped request tagged for one specific venue.
    pub(in crate::finalizers::multi_venue) fn request_for(&self, venue_id: &str, pay_value: Nat) -> SwapRequest {
        SwapRequest {
            pay_asset: self.total_pay.token.asset_id(),
            pay_amount: ChainTokenAmount::from_raw(self.total_pay.token.clone(), pay_value),
            receive_asset: self.receive_asset.clone(),
            receive_address: self.receive_address.clone(),
            max_slippage_bps: self.max_execution_slippage_bps,
            venue_hint: Some(venue_id.to_string()),
        }
    }

    fn is_icpswap_supported_pair(&self) -> bool {
        supports_pair(&self.total_pay.token, &self.receive_asset)
    }

    fn meets_cex_minimum(&self, amount: &ChainTokenAmount, minimum_usd: f64) -> bool {
        if minimum_usd <= 0.0 {
            return true;
        }
        // An unusable price makes the notional unknown, not zero. Reporting
        // unknown as below-minimum would filter every overflow venue out of
        // `best_executable_overflow` and push `plan_split_or_fallback` into
        // forcing the whole amount through ICPSwap at an impact it already
        // rejected. Defer to normal sizing and let the venue apply its own
        // minimum instead.
        let Some(price) = self.pay_reference_price_usd else {
            return true;
        };
        let notional = amount.to_f64() * price;
        notional.is_finite() && notional >= minimum_usd
    }
}

/// Converts a RAY-scaled receipt price into USD, or `None` when it cannot size a
/// notional. Zero, negative, and values `to_f64` cannot represent (it saturates
/// to infinity) are all absent prices, not cheap ones.
pub(crate) fn reference_price_usd(ref_price_ray: &Nat) -> Option<f64> {
    let price = ref_price_ray.0.to_f64()? / RAY_PRICE_SCALE;
    (price.is_finite() && price > 0.0).then_some(price)
}

fn positive_price(price_ray: &Nat) -> Option<Nat> {
    (price_ray > &Nat::from(0u8)).then(|| price_ray.clone())
}

/// One trillion cycles at the configured USD rate, as a RAY price.
fn cycles_price_ray(usd_per_trillion: f64) -> Result<Nat, String> {
    let nano_usd = (usd_per_trillion * 1e9).round();
    if !nano_usd.is_finite() || nano_usd <= 0.0 {
        return Err(format!("invalid cycles price {usd_per_trillion}"));
    }
    Ok(Nat::from(nano_usd as u128) * Nat::from(10u128.pow(18)))
}

/// A quote's priced side costs in receive-token units.
fn side_cost_total(preview: &VenueRoutePreview) -> Nat {
    preview
        .priced_side_costs
        .iter()
        .flatten()
        .fold(Nat::from(0u8), |total, priced| {
            total + priced.receive_equivalent.clone()
        })
}

/// An output after side costs, never below zero.
fn after_side_costs(output: &Nat, side_costs: &Nat) -> Nat {
    crate::utils::nat_saturating_sub(output, side_costs)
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

/// Maps a ledger token onto the symbol the price oracle is keyed by.
///
/// The registry names chain-key wrappers after their ledger (`ckUSDC`) while the
/// oracle prices the underlying asset (`USDC`), so the prefix is stripped here.
pub(in crate::finalizers::multi_venue) fn oracle_price_symbol(token: &ChainToken) -> String {
    let symbol = token.symbol();
    match symbol.strip_prefix("ck") {
        Some(underlying) if !underlying.is_empty() => underlying.to_string(),
        _ => symbol,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IcpswapFirstPlannerError {
    #[error("invalid ICPSwap-first planner input: {0}")]
    InvalidInput(String),
    #[error("no viable ICPSwap-first route: {0}")]
    NoViableRoute(String),
    /// The amount is below the configured execution minimum of every overflow
    /// venue. `preview_overflow` decides this from the amount alone, before any
    /// venue is asked; after quoting it also covers the case where every venue
    /// answered and none can execute. Unlike `NoViableRoute` this is a property
    /// of the amount, so retrying cannot resolve it and the caller may move the
    /// collateral out of the swap path.
    ///
    /// Never construct this while any venue failed to quote: an outage may end,
    /// and a retry would then produce a real route. Callers that reached the
    /// overflow preview through a venue failure downgrade it to `NoViableRoute`.
    #[error("no venue can execute this amount: {0}")]
    BelowVenueMinimum(String),
    /// Collateral that the bot held as supply shares would swap below its floor.
    /// The caller moves it to the recovery account and does not try again.
    #[error("held collateral is below its swap floor: {0}")]
    NotInProfit(String),
}

/// Returns ICPSwap's refusal text when its exact re-quote of a split leg failed. A later try can work.
fn exact_quote_rejected(error: &IcpswapFirstPlannerError) -> String {
    format!("ICPSwap exact quote rejected ({error})")
}

/// What ICPSwap answered before the whole amount went to the overflow venues.
#[derive(Debug, Clone, PartialEq, Eq)]
enum IcpswapEvidence {
    /// ICPSwap does not carry the pair, or it is not enabled.
    NotCarried,
    /// Every quote of the safe-amount search had a price above the impact limit, down to the search tolerance.
    NoSafeAmount,
    /// ICPSwap refused the whole amount as below its minimum. A later try cannot change it.
    BelowMinimum(String),
    /// The ICPSwap plan has a price, but it is below the profit floor.
    BelowFloor(String),
    /// ICPSwap gave no usable price, or its plan failed another check. A later try can work.
    Unpriced(String),
}

/// Returns the planner error when the overflow venues found no route, with what ICPSwap answered.
/// It returns `NotInProfit` only for a held row when every venue answered conclusively,
/// and at least one plan was below the floor.
fn miss_error(miss: OverflowMiss, icpswap: &IcpswapEvidence, held: bool) -> IcpswapFirstPlannerError {
    use IcpswapEvidence as Icpswap;
    use IcpswapFirstPlannerError::{BelowVenueMinimum, NoViableRoute, NotInProfit};
    let error = match (miss, icpswap) {
        // ICPSwap took no part, so the overflow venues decide.
        (OverflowMiss::BelowFloor(summary), Icpswap::NotCarried | Icpswap::NoSafeAmount) => NotInProfit(summary),
        (miss, Icpswap::NotCarried | Icpswap::NoSafeAmount) => miss.into_error(),
        (OverflowMiss::BelowFloor(summary), Icpswap::BelowMinimum(reason) | Icpswap::BelowFloor(reason))
        | (OverflowMiss::BelowMinimum(summary), Icpswap::BelowFloor(reason)) => {
            NotInProfit(format!("{reason}; {summary}"))
        }
        (OverflowMiss::BelowMinimum(summary), Icpswap::BelowMinimum(reason)) => {
            BelowVenueMinimum(format!("{reason}; {summary}"))
        }
        (OverflowMiss::Inconclusive(summary), Icpswap::BelowMinimum(reason) | Icpswap::BelowFloor(reason))
        | (
            OverflowMiss::BelowFloor(summary)
            | OverflowMiss::BelowMinimum(summary)
            | OverflowMiss::Inconclusive(summary),
            Icpswap::Unpriced(reason),
        ) => NoViableRoute(format!("{reason}; {summary}")),
    };
    // Only held collateral leaves the swap path for its price.
    match error {
        NotInProfit(reason) if !held => NoViableRoute(reason),
        other => other,
    }
}

/// Returns the prefix legs that a held row checks its CEX candidates with, or None for a row that is not held.
fn floor_prefix<'a>(input: &IcpswapFirstPlanInput, prefix: &'a [VenueRoutePreview]) -> Option<&'a [VenueRoutePreview]> {
    input.held_as_shares.then_some(prefix)
}

/// What the search for a safe ICPSwap amount found.
enum IcpswapSearch {
    /// The quote of the largest amount within the impact limit.
    Safe(Box<VenueRoutePreview>),
    /// Every quote of the search had a price above the limit, down to the search tolerance.
    NoSafeAmount,
    /// A quote failed, or the search stopped before its tolerance. A later try can find a safe amount.
    Unpriced(String),
}

/// The combined output of a candidate plan, after side costs, against the debt that it repays.
struct PlanEdge {
    estimated_receive: ChainTokenAmount,
    conservative_receive: ChainTokenAmount,
    side_cost: Nat,
    net_receive: ChainTokenAmount,
    combined_net_edge_bps: f64,
    required_edge_bps: i32,
    clears_floor: bool,
}

pub struct IcpswapFirstPlanner {
    venues: Arc<VenueRegistry>,
    overflow_venue_ids: Vec<String>,
    config: IcpswapFirstPlannerConfig,
    price_oracle: Option<Arc<dyn PriceOracle>>,
}

impl IcpswapFirstPlanner {
    /// Builds a planner from an ordered adapter list and verifies that every
    /// venue required by the strategy is registered exactly once.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn new(
        adapters: Vec<Arc<dyn MultiVenueAdapter>>,
        config: IcpswapFirstPlannerConfig,
    ) -> Result<Self, IcpswapFirstPlannerError> {
        let venues = Arc::new(VenueRegistry::new(adapters).map_err(IcpswapFirstPlannerError::InvalidInput)?);
        Self::from_registry(venues, config)
    }

    pub(in crate::finalizers::multi_venue) fn from_registry(
        venues: Arc<VenueRegistry>,
        config: IcpswapFirstPlannerConfig,
    ) -> Result<Self, IcpswapFirstPlannerError> {
        config.validate()?;
        if let Some(target_usd) = config.icpswap_test_allocation_usd
            && target_usd < ORACLE_GUARD_MIN_TEST_ALLOCATION_USD
        {
            warn!("{}", oracle_guard_waiver_banner(target_usd));
        }
        if config.mexc_test_allocation_usd.is_some() {
            if !venues.contains(ICPSWAP_VENUE_ID) || !venues.contains(MEXC_VENUE_ID) {
                return Err(IcpswapFirstPlannerError::InvalidInput(
                    "the test MEXC allocation needs ICPSwap and MEXC enabled".to_string(),
                ));
            }
            // Without Kraken, both settings would fix the same ICPSwap and MEXC split.
            if config.icpswap_test_allocation_usd.is_some() && !venues.contains(KRAKEN_VENUE_ID) {
                return Err(IcpswapFirstPlannerError::InvalidInput(
                    "without Kraken, set ICPSWAP_TEST_ALLOCATION_USD or MEXC_TEST_ALLOCATION_USD, not both".to_string(),
                ));
            }
        }
        let overflow_venue_ids = cex_policy_order(
            venues
                .venue_ids()
                .into_iter()
                .filter(|venue_id| venue_id != ICPSWAP_VENUE_ID)
                .collect(),
        );
        Ok(Self {
            venues,
            overflow_venue_ids,
            config,
            price_oracle: None,
        })
    }

    /// Supplies the oracle the venue guard reads at planning time. Without one
    /// the guard falls back to the receipt prices while they are younger than
    /// `oracle_snapshot_max_age_secs`.
    pub(in crate::finalizers::multi_venue) fn with_price_oracle(mut self, price_oracle: Arc<dyn PriceOracle>) -> Self {
        self.price_oracle = Some(price_oracle);
        self
    }

    /// Quotes eligible venues and applies the ICPSwap-first allocation policy
    /// without writing the WAL or executing any swap.
    pub async fn plan(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        input.validate()?;

        // Resolve the guard's oracle prices once, before any venue is quoted, so
        // every leg of one plan is bounded against the same reference.
        let resolved = self.resolve_oracle_prices(input, quoted_at).await;
        let input = &resolved;
        let context = input.planning_context();

        if !input.is_icpswap_supported_pair() || !self.venues.contains(ICPSWAP_VENUE_ID) {
            return self.plan_overflow_only(input, quoted_at).await;
        }

        if let Some(target_usd) = self.config.icpswap_test_allocation_usd {
            return self.plan_test_fixed_icpswap_split(input, quoted_at, target_usd).await;
        }
        if let Some(target_usd) = self.config.mexc_test_allocation_usd
            && !self.venues.contains(KRAKEN_VENUE_ID)
            && let Some(state) = self.plan_test_fixed_mexc_split(input, quoted_at, target_usd).await
        {
            return Ok(state);
        }

        // The common safe-ICPSwap path needs no CEX data. Quote ICPSwap alone
        // first so adding overflow venues does not add unconditional latency or
        // API load to every liquidation.
        let quotes = self
            .venues
            .preview_venues(&context, &[ICPSWAP_VENUE_ID.to_string()], |venue_id| {
                input.request_for(venue_id, input.total_pay.value.clone())
            })
            .await
            .map_err(IcpswapFirstPlannerError::InvalidInput)?;
        let quotes = self.drop_invalid_quotes(input, quotes);
        let quotes = self.price_quote_book(input, quotes).await;
        let icpswap = quotes
            .get(ICPSWAP_VENUE_ID)
            .ok_or_else(|| IcpswapFirstPlannerError::InvalidInput("ICPSwap full preview is missing".to_string()))?;

        match &icpswap.outcome {
            VenuePreviewOutcome::Quoted(preview) if self.is_safe_icpswap(preview) => {
                self.build_or_overflow(
                    input,
                    vec![preview.clone()],
                    MultiVenueAllocationReason::SingleVenue {
                        venue_id: ICPSWAP_VENUE_ID.to_string(),
                    },
                    quoted_at,
                )
                .await
            }
            VenuePreviewOutcome::Quoted(_) if self.overflow_venue_ids.is_empty() => {
                Err(IcpswapFirstPlannerError::NoViableRoute(
                    "ICPSwap full quote exceeds the price-impact limit and no overflow venue is enabled".to_string(),
                ))
            }
            VenuePreviewOutcome::Quoted(_) => self.plan_split_or_fallback(input, quoted_at).await,
            VenuePreviewOutcome::BelowMinimum(error) => {
                let icpswap = IcpswapEvidence::BelowMinimum(format!("ICPSwap amount below minimum ({error})"));
                self.plan_full_overflow(input, quoted_at, icpswap).await
            }
            VenuePreviewOutcome::Unavailable(error) | VenuePreviewOutcome::Invalid(error) => {
                let icpswap = IcpswapEvidence::Unpriced(format!("ICPSwap quote rejected ({error})"));
                self.plan_full_overflow(input, quoted_at, icpswap).await
            }
        }
    }

    /// Test-only deterministic split used to exercise concurrent venue status
    /// and execution. Normal price-impact allocation remains unchanged when
    /// the override is absent.
    async fn plan_test_fixed_icpswap_split(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
        target_usd: f64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        if self.overflow_venue_ids.is_empty() {
            return Err(IcpswapFirstPlannerError::NoViableRoute(
                "test ICPSwap split requires an enabled overflow venue".to_string(),
            ));
        }
        let reference_price = input.pay_reference_price_usd.ok_or_else(|| {
            IcpswapFirstPlannerError::NoViableRoute(
                "test ICPSwap USD split requires a positive collateral reference price".to_string(),
            )
        })?;
        let icpswap_value =
            ChainTokenAmount::from_formatted(input.total_pay.token.clone(), target_usd / reference_price).value;
        if icpswap_value == Nat::from(0u8) {
            return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                "test ICPSwap allocation ${target_usd:.2} rounds to zero native units"
            )));
        }
        if icpswap_value >= input.total_pay.value {
            return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                "received collateral is too small to split ${target_usd:.2} to ICPSwap and leave a CEX remainder"
            )));
        }

        let remainder_value = input.total_pay.value.clone() - icpswap_value.clone();
        let remainder = ChainTokenAmount::from_raw(input.total_pay.token.clone(), remainder_value.clone());
        if !input.meets_cex_minimum(&remainder, self.config.cex_min_exec_usd) {
            return self.plan_below_minimum_remainder(input, quoted_at).await;
        }

        let icpswap_request = input.request_for(ICPSWAP_VENUE_ID, icpswap_value);
        // Only the forced leg is exempted; the MEXC remainder holds the bulk of
        // the collateral and is large enough for the guard to mean something.
        let unguarded_input = self.oracle_guard_waived_for_test_leg(target_usd).then(|| {
            warn!(
                "[multi-venue] liq_id={} oracle quote guard waived for the ${target_usd:.2} ICPSwap test leg",
                input.liquidation_id
            );
            let mut unguarded = input.clone();
            unguarded.pay_reference_price_ray = None;
            unguarded.receive_reference_price_ray = None;
            unguarded
        });
        let icpswap_input = unguarded_input.as_ref().unwrap_or(input);
        let (icpswap_result, overflow_result) = tokio::join!(
            self.preview_exact(icpswap_input, ICPSWAP_VENUE_ID, &icpswap_request),
            self.forced_or_ordered_overflow_previews(input, remainder_value, None),
        );
        let icpswap = icpswap_result?;
        if !self.is_safe_icpswap(&icpswap) {
            return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                "test ICPSwap allocation impact {:.2} bps is not below {:.2} bps",
                icpswap.quote.estimated_price_impact_bps,
                self.icpswap_limit_bps(&icpswap)
            )));
        }
        let mut previews = vec![icpswap];
        previews.extend(overflow_result?.map_err(OverflowMiss::into_error)?);

        self.build_state(input, previews, MultiVenueAllocationReason::PriceImpactSplit, quoted_at)
    }

    /// Test-only split without Kraken: MEXC takes the fixed USD amount and
    /// ICPSwap takes the rest. `None` lets the normal plan run, because a test
    /// setting must never fail a plan.
    async fn plan_test_fixed_mexc_split(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
        target_usd: f64,
    ) -> Option<MultiVenueExecutionState> {
        let Some(reference_price) = input.pay_reference_price_usd else {
            warn!(
                "[multi-venue] liq_id={} forced MEXC split skipped: no collateral reference price",
                input.liquidation_id
            );
            return None;
        };
        let mexc_value =
            ChainTokenAmount::from_formatted(input.total_pay.token.clone(), target_usd / reference_price).value;
        if mexc_value == 0u8 || mexc_value >= input.total_pay.value {
            warn!(
                "[multi-venue] liq_id={} forced MEXC split skipped: ${target_usd:.2} to MEXC leaves no ICPSwap remainder",
                input.liquidation_id
            );
            return None;
        }
        warn!(
            "[multi-venue] liq_id={} TEST-ONLY forced split: ${target_usd:.2} to MEXC, remainder to ICPSwap",
            input.liquidation_id
        );
        let icpswap_request = input.request_for(ICPSWAP_VENUE_ID, input.total_pay.value.clone() - mexc_value.clone());
        let (mexc, icpswap) = tokio::join!(
            self.preview_safe_cex(input, MEXC_VENUE_ID, mexc_value),
            self.preview_exact(input, ICPSWAP_VENUE_ID, &icpswap_request),
        );
        let abandoned = match (mexc, icpswap) {
            (Err(error), _) => format!("{MEXC_VENUE_ID} could not quote its forced ${target_usd:.2} leg ({error})"),
            (_, Err(error)) => format!("{ICPSWAP_VENUE_ID} could not quote the remainder ({error})"),
            (Ok(_), Ok(icpswap)) if !self.is_safe_icpswap(&icpswap) => format!(
                "{ICPSWAP_VENUE_ID} remainder impact {:.2} bps is not below {:.2} bps",
                icpswap.quote.estimated_price_impact_bps,
                self.icpswap_limit_bps(&icpswap)
            ),
            (Ok(mexc), Ok(icpswap)) => match self.build_state(
                input,
                vec![icpswap, mexc],
                MultiVenueAllocationReason::PriceImpactSplit,
                quoted_at,
            ) {
                Ok(state) => return Some(state),
                Err(error) => format!("the split plan was rejected ({error})"),
            },
        };
        // Loudly, because the run no longer tests the split it was configured for.
        warn!(
            "[multi-venue] liq_id={} forced MEXC split abandoned: {abandoned}; planning normally",
            input.liquidation_id
        );
        None
    }

    // Avoids a dust overflow leg by re-quoting the full amount on ICPSwap with
    // the narrowly relaxed fallback cap. If that quote is still too expensive,
    // the full amount is sent to the best executable overflow venue.
    async fn plan_below_minimum_remainder(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let icpswap_request = input.request_for(ICPSWAP_VENUE_ID, input.total_pay.value.clone());
        let icpswap = match self.preview_exact(input, ICPSWAP_VENUE_ID, &icpswap_request).await {
            Ok(icpswap) => icpswap,
            Err(error) => {
                let icpswap = IcpswapEvidence::Unpriced(exact_quote_rejected(&error));
                return self.plan_full_overflow(input, quoted_at, icpswap).await;
            }
        };
        if self.is_safe_dust_fallback_icpswap(&icpswap) {
            return self
                .build_or_overflow(
                    input,
                    vec![icpswap],
                    MultiVenueAllocationReason::RemainderBelowMinimum {
                        skipped_venue_ids: self.overflow_venue_ids.clone(),
                        selected_venue_id: ICPSWAP_VENUE_ID.to_string(),
                    },
                    quoted_at,
                )
                .await;
        }

        let overflow = self
            .full_amount_overflow(
                input,
                &IcpswapEvidence::Unpriced(
                    "full ICPSwap quote exceeds the dust-fallback price-impact limit and the below-minimum remainder cannot be split"
                        .to_string(),
                ),
            )
            .await?;
        let mut skipped_venue_ids = vec![ICPSWAP_VENUE_ID.to_string()];
        skipped_venue_ids.extend(
            self.overflow_venue_ids
                .iter()
                .filter(|venue_id| overflow.iter().all(|leg| leg.venue_id != **venue_id))
                .cloned(),
        );
        let reason = Self::overflow_reason(&overflow, |selected_venue_id| {
            MultiVenueAllocationReason::RemainderBelowMinimum {
                skipped_venue_ids,
                selected_venue_id,
            }
        });
        self.build_state(input, overflow, reason, quoted_at)
    }

    // Runs the complete allocation down the CEX waterfall; `icpswap` says why ICPSwap took no part.
    // The error comes from `miss_error`, which decides between a retry and a sweep.
    async fn full_amount_overflow(
        &self,
        input: &IcpswapFirstPlanInput,
        icpswap: &IcpswapEvidence,
    ) -> Result<Vec<VenueRoutePreview>, IcpswapFirstPlannerError> {
        // With no other venue that carries the pair, ICPSwap's own minimum is the answer of every venue.
        let no_other_venue = !self
            .overflow_venue_ids
            .iter()
            .any(|venue_id| self.carries(input, venue_id, &input.total_pay.value));
        if no_other_venue {
            match icpswap {
                IcpswapEvidence::BelowMinimum(reason) => {
                    return Err(IcpswapFirstPlannerError::BelowVenueMinimum(reason.clone()));
                }
                // ICPSwap was the only venue with a price, and its plan was below the floor.
                IcpswapEvidence::BelowFloor(reason) if input.held_as_shares => {
                    return Err(IcpswapFirstPlannerError::NotInProfit(reason.clone()));
                }
                _ => {}
            }
        }
        match self
            .ordered_overflow_previews(input, input.total_pay.value.clone(), floor_prefix(input, &[]))
            .await?
        {
            Ok(legs) => Ok(legs),
            Err(miss) => Err(miss_error(miss, icpswap, input.held_as_shares)),
        }
    }

    /// One CEX leg keeps the reason its caller names; a waterfall of two or
    /// more legs is a price-impact split.
    fn overflow_reason(
        legs: &[VenueRoutePreview],
        single: impl FnOnce(String) -> MultiVenueAllocationReason,
    ) -> MultiVenueAllocationReason {
        match legs {
            [only] => single(only.venue_id.clone()),
            _ => MultiVenueAllocationReason::PriceImpactSplit,
        }
    }

    // Collateral ICPSwap cannot take goes down the CEX waterfall, or into the
    // forced test split when its setting is present.
    async fn plan_overflow_only(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        if self.overflow_venue_ids.is_empty() {
            return Err(IcpswapFirstPlannerError::NoViableRoute(
                "no enabled venue can accept this collateral asset".to_string(),
            ));
        }
        // ICPSwap does not carry this asset. Thus the overflow venues are all the venues.
        let overflow = match self
            .forced_or_ordered_overflow_previews(input, input.total_pay.value.clone(), floor_prefix(input, &[]))
            .await?
        {
            Ok(legs) => legs,
            Err(miss) => return Err(miss_error(miss, &IcpswapEvidence::NotCarried, input.held_as_shares)),
        };
        let reason = Self::overflow_reason(&overflow, |venue_id| MultiVenueAllocationReason::SingleVenue {
            venue_id,
        });
        // The waterfall checked the floor of a held row, so only `miss_error` sends a row to recovery.
        self.build_state(input, overflow, reason, quoted_at)
    }

    /// Builds the plan from a candidate that includes ICPSwap. If its profit or
    /// price check rejects it, the full amount goes to the overflow venues under
    /// the same checks before the planner gives up (audit L11).
    async fn build_or_overflow(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: Vec<VenueRoutePreview>,
        allocation_reason: MultiVenueAllocationReason,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let has_overflow = !self.overflow_venue_ids.is_empty();
        let (rejected, first_not_in_profit) = match self.build_state_final(input, previews, allocation_reason, quoted_at)
        {
            Err(IcpswapFirstPlannerError::NoViableRoute(reason)) if has_overflow => (reason, false),
            Err(IcpswapFirstPlannerError::NotInProfit(reason)) if has_overflow => (reason, true),
            built => return built,
        };
        let refusal = exact_quote_rejected(&IcpswapFirstPlannerError::NoViableRoute(rejected.clone()));
        // Held collateral goes to recovery only when both plans have a price and neither is in profit.
        // If the first plan failed for another reason, a new try can still find a route.
        let icpswap = if first_not_in_profit {
            IcpswapEvidence::BelowFloor(refusal)
        } else {
            IcpswapEvidence::Unpriced(refusal)
        };
        self.plan_full_overflow(input, quoted_at, icpswap)
            .await
            .map_err(|fallback| match fallback {
                IcpswapFirstPlannerError::NoViableRoute(reason) => {
                    IcpswapFirstPlannerError::NoViableRoute(format!("{rejected}; {reason}"))
                }
                IcpswapFirstPlannerError::NotInProfit(reason) => {
                    IcpswapFirstPlannerError::NotInProfit(format!("{rejected}; {reason}"))
                }
                other => other,
            })
    }

    /// Plans the whole amount on the overflow venues, for example when ICPSwap's final exact quote cannot be used.
    /// A held row goes to recovery only through `miss_error`, which needs a conclusive answer from ICPSwap too.
    async fn plan_full_overflow(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
        icpswap: IcpswapEvidence,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let overflow = self.full_amount_overflow(input, &icpswap).await?;
        let reason = Self::overflow_reason(&overflow, |selected_venue_id| {
            MultiVenueAllocationReason::VenueUnavailable {
                selected_venue_id,
                unavailable_venue_ids: vec![ICPSWAP_VENUE_ID.to_string()],
            }
        });
        // The waterfall checked the floor of a held row, so this build does not send a row to recovery.
        self.build_state(input, overflow, reason, quoted_at)
    }

    // Finds the largest safe ICPSwap leg, then either sends the remainder to
    // the best overflow venue or selects one safe full-amount venue when the
    // remainder cannot meet the overflow minimum.
    async fn plan_split_or_fallback(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let search = self.search_safe_icpswap(input).await?;
        let safe_value = match &search {
            IcpswapSearch::Safe(preview) => preview.request.pay_amount.value.clone(),
            IcpswapSearch::NoSafeAmount | IcpswapSearch::Unpriced(_) => Nat::from(0u8),
        };
        let remainder_value = input.total_pay.value.clone() - safe_value.clone();
        let remainder = ChainTokenAmount::from_raw(input.total_pay.token.clone(), remainder_value.clone());

        if !input.meets_cex_minimum(&remainder, self.config.cex_min_exec_usd) {
            return self.plan_below_minimum_remainder(input, quoted_at).await;
        }

        let search_icpswap = match search {
            IcpswapSearch::Safe(preview) => *preview,
            no_safe_amount => {
                let icpswap = match no_safe_amount {
                    IcpswapSearch::Unpriced(reason) => IcpswapEvidence::Unpriced(reason),
                    _ => IcpswapEvidence::NoSafeAmount,
                };
                let overflow = self.full_amount_overflow(input, &icpswap).await?;
                let reason = Self::overflow_reason(&overflow, |venue_id| MultiVenueAllocationReason::SingleVenue {
                    venue_id,
                });
                return self.build_state(input, overflow, reason, quoted_at);
            }
        };

        let icpswap_request = input.request_for(ICPSWAP_VENUE_ID, safe_value);
        // A held row checks the remainder against the search quote here, and against the final quote below.
        let search_prefix = [search_icpswap];
        let (icpswap_result, overflow_result) = tokio::join!(
            self.preview_exact(input, ICPSWAP_VENUE_ID, &icpswap_request),
            self.ordered_overflow_previews(input, remainder_value.clone(), floor_prefix(input, &search_prefix)),
        );
        let icpswap = match icpswap_result {
            Ok(icpswap) => icpswap,
            Err(error) => {
                let icpswap = IcpswapEvidence::Unpriced(exact_quote_rejected(&error));
                return self.plan_full_overflow(input, quoted_at, icpswap).await;
            }
        };
        if !self.is_safe_icpswap(&icpswap) {
            // An exact quote that comes back unsafe is no more usable than one
            // that failed outright, so it takes the same route: re-quote the full
            // amount on overflow venues instead of abandoning a liquidation that
            // a single venue could still execute. This has to be decided before
            // the remainder is resolved, because the split is already dead here:
            // letting a remainder that no venue will quote fail first would
            // report that failure instead of taking the fallback.
            let error = IcpswapFirstPlannerError::NoViableRoute(format!(
                "exact ICPSwap allocation impact {:.2} bps is not below {:.2} bps",
                icpswap.quote.estimated_price_impact_bps,
                self.icpswap_limit_bps(&icpswap)
            ));
            let icpswap = IcpswapEvidence::Unpriced(exact_quote_rejected(&error));
            return self.plan_full_overflow(input, quoted_at, icpswap).await;
        }

        let overflow = match self
            .final_remainder(input, &icpswap, remainder_value, overflow_result?)
            .await?
        {
            Ok(legs) => legs,
            // Every split with the final ICPSwap quote is below the floor, so the whole amount goes to the exchanges.
            Err(OverflowMiss::BelowFloor(reason)) => {
                return self
                    .plan_full_overflow(input, quoted_at, IcpswapEvidence::BelowFloor(reason))
                    .await;
            }
            Err(miss) => return Err(miss.into_error()),
        };
        let mut previews = vec![icpswap];
        previews.extend(overflow);

        self.build_or_overflow(input, previews, MultiVenueAllocationReason::PriceImpactSplit, quoted_at)
            .await
    }

    /// Returns the CEX legs of a split, checked with ICPSwap's final quote.
    /// The concurrent waterfall used the search quote, so a held row walks again when that changes the answer.
    async fn final_remainder(
        &self,
        input: &IcpswapFirstPlanInput,
        icpswap: &VenueRoutePreview,
        remainder_value: Nat,
        first: Result<Vec<VenueRoutePreview>, OverflowMiss>,
    ) -> Result<Result<Vec<VenueRoutePreview>, OverflowMiss>, IcpswapFirstPlannerError> {
        if !input.held_as_shares {
            return Ok(first);
        }
        let final_prefix = std::slice::from_ref(icpswap);
        match first {
            Ok(legs) => {
                let previews: Vec<VenueRoutePreview> = final_prefix.iter().chain(&legs).cloned().collect();
                if self.floor_miss(input, &previews)?.is_none() {
                    return Ok(Ok(legs));
                }
            }
            Err(OverflowMiss::BelowFloor(_)) => {}
            // A minimum does not depend on the ICPSwap quote, and an inconclusive search gets a new try.
            Err(miss) => return Ok(Err(miss)),
        }
        self.ordered_overflow_previews(input, remainder_value, Some(final_prefix))
            .await
    }

    // Binary-searches for the largest amount whose confirmed ICPSwap impact
    // remains strictly below the configured limit. Quote failures are unsafe.
    async fn search_safe_icpswap(
        &self,
        input: &IcpswapFirstPlanInput,
    ) -> Result<IcpswapSearch, IcpswapFirstPlannerError> {
        // `lower` is always zero or an amount backed by a confirmed safe quote.
        // `upper` is the smallest amount currently known to be unsafe or
        // unquotable. We never return `upper` as an allocation.
        let mut lower = Nat::from(0u8);
        let mut upper = input.total_pay.value.clone();

        // Searching more precisely than one ledger fee is not executable, and
        // total_pay / 10_000 caps relative allocation error at one basis point.
        let proportional_tolerance = input.total_pay.value.clone() / Nat::from(BPS_DENOMINATOR);
        let tolerance = max(Nat::from(1u8), max(input.total_pay.token.fee(), proportional_tolerance));

        // Keep the complete quote, not only its amount, so the returned lower
        // bound is always the last amount that was positively confirmed safe.
        let mut last_safe = None;
        let mut failure: Option<String> = None;

        for _ in 0..self.config.max_search_iterations {
            let range = upper.clone() - lower.clone();
            if range <= tolerance {
                break;
            }

            // Halve the remaining interval. The equality guard prevents a
            // non-progressing loop when integer division rounds to a bound.
            let midpoint = (lower.clone() + upper.clone()) / Nat::from(2u8);
            if midpoint == lower || midpoint == upper {
                break;
            }
            let request = input.request_for(ICPSWAP_VENUE_ID, midpoint.clone());
            match self.preview_exact(input, ICPSWAP_VENUE_ID, &request).await {
                Ok(preview) if self.is_safe_icpswap(&preview) => {
                    // Safe midpoint: retain its quote and search higher.
                    lower = midpoint;
                    last_safe = Some(preview);
                }
                // Unsafe impact, an unavailable quote, or a malformed quote all
                // mean this midpoint is not confirmed safe; continue below it.
                Ok(_) => upper = midpoint,
                Err(error) => {
                    failure.get_or_insert_with(|| error.to_string());
                    upper = midpoint;
                }
            }
        }

        // A failed quote may hide a safe amount, so without a safe amount the result is `Unpriced`.
        Ok(match (last_safe, failure) {
            (Some(preview), _) => IcpswapSearch::Safe(Box::new(preview)),
            (None, Some(error)) => IcpswapSearch::Unpriced(format!("ICPSwap safe-amount search failed ({error})")),
            (None, None) if upper - lower <= tolerance => IcpswapSearch::NoSafeAmount,
            (None, None) => {
                IcpswapSearch::Unpriced("ICPSwap safe-amount search stopped before its tolerance".to_string())
            }
        })
    }

    /// Whether the forced test leg is too small for the oracle guard to say
    /// anything about its price.
    ///
    /// ICPSwap reserves three input ledger fees before the pool sees the money,
    /// and the guard measures against the whole allocation. That gap is a share
    /// of the leg, so on a small one it can exceed the entire discount budget by
    /// itself -- three ckUSDC transfers are 3% of a $1 leg -- and the guard would
    /// reject a quote priced perfectly.
    fn oracle_guard_waived_for_test_leg(&self, target_usd: f64) -> bool {
        target_usd < ORACLE_GUARD_MIN_TEST_ALLOCATION_USD
    }

    // The threshold is strict: exactly 100 bps is not below a 100 bps limit.
    /// The limit a quote answers to. A route over several pools has its own,
    /// because every pool on the way adds its fee and its slippage.
    fn icpswap_limit_bps(&self, preview: &VenueRoutePreview) -> f64 {
        if preview.quote.legs.len() > 1 {
            self.config.max_route_cost_bps
        } else {
            self.config.max_price_impact_bps
        }
    }

    fn is_safe_icpswap(&self, preview: &VenueRoutePreview) -> bool {
        preview.quote.estimated_price_impact_bps < self.icpswap_limit_bps(preview)
    }

    // This relaxed cap applies only when the overflow remainder cannot meet
    // its venue minimum. "Up to" is inclusive at exactly the configured cap.
    fn is_safe_dust_fallback_icpswap(&self, preview: &VenueRoutePreview) -> bool {
        preview.quote.estimated_price_impact_bps
            <= self
                .config
                .dust_fallback_max_price_impact_bps
                .max(self.icpswap_limit_bps(preview))
    }

    // Re-quotes one venue for an exact allocation and verifies that its state,
    // request, and assets match what the planner asked for.
    async fn preview_exact(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        request: &SwapRequest,
    ) -> Result<VenueRoutePreview, IcpswapFirstPlannerError> {
        let adapter = self.venues.adapter(venue_id).ok_or_else(|| {
            IcpswapFirstPlannerError::InvalidInput(format!("venue adapter `{venue_id}` is not registered"))
        })?;
        let context = input.planning_context();
        let mut preview = adapter.preview(&context, request).await.map_err(|error| {
            IcpswapFirstPlannerError::NoViableRoute(format!("{} preview failed: {error}", adapter.venue_id()))
        })?;
        self.validate_venue_preview(input, adapter.venue_id(), request, &preview)?;
        self.price_side_costs(input, &mut preview).await.map_err(|error| {
            IcpswapFirstPlannerError::NoViableRoute(format!(
                "{} side costs cannot be priced: {error}",
                adapter.venue_id()
            ))
        })?;
        Ok(preview)
    }

    /// Prices every quoted venue's side costs. A venue whose costs cannot be
    /// priced becomes Invalid, so it cannot win on a cost nobody knows.
    async fn price_quote_book(&self, input: &IcpswapFirstPlanInput, mut quotes: VenueQuoteBook) -> VenueQuoteBook {
        for venue in quotes.iter_mut() {
            if let VenuePreviewOutcome::Quoted(preview) = &mut venue.outcome
                && let Err(error) = self.price_side_costs(input, preview).await
            {
                venue.outcome = VenuePreviewOutcome::Invalid(format!("side costs cannot be priced: {error}"));
            }
        }
        quotes
    }

    /// Converts a quote's side costs into receive-token units at the plan's
    /// prices (audit L10). The prices are kept, so the realized cost converts the same way.
    async fn price_side_costs(
        &self,
        input: &IcpswapFirstPlanInput,
        preview: &mut VenueRoutePreview,
    ) -> Result<(), String> {
        let mut priced = Vec::with_capacity(preview.side_costs.len());
        if !preview.side_costs.is_empty() {
            let receive_price = input
                .receive_reference_price_ray
                .clone()
                .ok_or_else(|| "no receive-token price to value them".to_string())?;
            let receive_decimals = preview.conservative_receive.token.decimals();
            for cost in &preview.side_costs {
                let cost_price = self.side_cost_price(input, &cost.symbol).await?;
                priced.push(PricedSideCost::new(
                    cost.clone(),
                    cost_price,
                    receive_price.clone(),
                    receive_decimals,
                )?);
            }
        }
        preview.priced_side_costs = Some(priced);
        Ok(())
    }

    /// The RAY USD price of a side cost's asset. Cycles use the configured XDR
    /// rate; the pair's own assets reuse the prices the plan already holds.
    async fn side_cost_price(&self, input: &IcpswapFirstPlanInput, symbol: &str) -> Result<Nat, String> {
        if symbol == CYCLES_SYMBOL {
            return cycles_price_ray(self.config.cycles_usd_per_trillion);
        }
        let known = [
            (
                oracle_price_symbol(&input.total_pay.token),
                &input.pay_reference_price_ray,
            ),
            (
                oracle_price_symbol(&input.debt_repaid.token),
                &input.receive_reference_price_ray,
            ),
        ];
        if let Some(price) = known
            .iter()
            .find(|(known_symbol, _)| known_symbol.eq_ignore_ascii_case(symbol))
            .and_then(|(_, price)| price.as_ref())
        {
            return Ok(price.clone());
        }
        let oracle = self
            .price_oracle
            .as_ref()
            .ok_or_else(|| format!("no oracle to price {symbol}"))?;
        let (price, _) = oracle.get_price(symbol, USD_QUOTE_CURRENCY).await?;
        positive_price(&price).ok_or_else(|| format!("the oracle returned a non-positive {symbol} price"))
    }

    // Converts malformed responses into per-venue Invalid outcomes so one bad
    // quote cannot prevent valid venues from being considered.
    fn drop_invalid_quotes(&self, input: &IcpswapFirstPlanInput, mut quotes: VenueQuoteBook) -> VenueQuoteBook {
        for venue in quotes.iter_mut() {
            let validation_error = match &venue.outcome {
                VenuePreviewOutcome::Quoted(preview) => self
                    .validate_venue_preview(input, &venue.venue_id, &venue.request, preview)
                    .err(),
                VenuePreviewOutcome::Unavailable(_)
                | VenuePreviewOutcome::Invalid(_)
                | VenuePreviewOutcome::BelowMinimum(_) => None,
            };
            if let Some(error) = validation_error {
                venue.outcome = VenuePreviewOutcome::Invalid(error.to_string());
            }
        }
        quotes
    }

    /// Prefers a live oracle read over the prices recorded on the receipt.
    ///
    /// The recorded prices are captured before the liquidation executes, so by
    /// planning time the market may have moved and a one-sided guard would
    /// reject quotes that are honest at the current price. They are used only as
    /// a fallback, and only while young enough; past that the guard stands down
    /// instead of blocking collateral the liquidation already holds.
    async fn resolve_oracle_prices(&self, input: &IcpswapFirstPlanInput, quoted_at: i64) -> IcpswapFirstPlanInput {
        let mut resolved = input.clone();
        if let Some((pay_price, receive_price)) = self.live_oracle_prices(input).await {
            debug!(
                "[multi-venue] liq_id={} using live oracle prices for the venue quote guard",
                input.liquidation_id
            );
            resolved.pay_reference_price_ray = Some(pay_price);
            resolved.receive_reference_price_ray = Some(receive_price);
            return resolved;
        }
        if resolved.pay_reference_price_ray.is_none() {
            return resolved;
        }

        // An unknown capture time is treated as too old: it cannot be shown to
        // describe the current market.
        let age_secs = input
            .reference_price_captured_at
            .map(|captured_at| quoted_at.saturating_sub(captured_at));
        match age_secs {
            Some(age) if age <= self.config.oracle_snapshot_max_age_secs => {
                debug!(
                    "[multi-venue] liq_id={} oracle unavailable; using recorded prices from {age}s ago",
                    input.liquidation_id
                );
            }
            _ => {
                warn!(
                    "[multi-venue] liq_id={} oracle unavailable and recorded prices are stale (age={:?}s, max={}s); skipping the venue quote oracle guard",
                    input.liquidation_id, age_secs, self.config.oracle_snapshot_max_age_secs
                );
                resolved.pay_reference_price_ray = None;
                resolved.receive_reference_price_ray = None;
            }
        }
        resolved
    }

    /// Reads both sides of the pair from the oracle, or `None` when no oracle is
    /// configured, or when either price is missing or unusable. A partial answer
    /// is never mixed with a recorded price: the two must describe one instant.
    async fn live_oracle_prices(&self, input: &IcpswapFirstPlanInput) -> Option<(Nat, Nat)> {
        let oracle = self.price_oracle.as_ref()?;
        let pay_symbol = oracle_price_symbol(&input.total_pay.token);
        let receive_symbol = oracle_price_symbol(&input.debt_repaid.token);
        let (pay, receive) = tokio::join!(
            oracle.get_price(&pay_symbol, USD_QUOTE_CURRENCY),
            oracle.get_price(&receive_symbol, USD_QUOTE_CURRENCY),
        );
        match (pay, receive) {
            (Ok((pay_price, _)), Ok((receive_price, _))) => {
                match (positive_price(&pay_price), positive_price(&receive_price)) {
                    (Some(pay_price), Some(receive_price)) => Some((pay_price, receive_price)),
                    _ => {
                        warn!(
                            "[multi-venue] liq_id={} oracle returned a non-positive price for {pay_symbol} or {receive_symbol}",
                            input.liquidation_id
                        );
                        None
                    }
                }
            }
            (pay, receive) => {
                warn!(
                    "[multi-venue] liq_id={} live oracle read failed ({pay_symbol}: {:?}, {receive_symbol}: {:?})",
                    input.liquidation_id,
                    pay.err(),
                    receive.err()
                );
                None
            }
        }
    }

    /// Checks every venue quote in one place, including ICPSwap and MEXC.
    ///
    /// The quote must match what was asked for and must not sit far below the
    /// oracle-implied output. Venue code only builds the quote, so no venue can
    /// skip either half.
    ///
    /// The bound applies to the estimated output. `meets_minimum_edge` is the
    /// floor on the conservative output, which legitimately sits an execution
    /// slippage and a ledger fee below the estimate.
    fn validate_venue_preview(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        request: &SwapRequest,
        preview: &VenueRoutePreview,
    ) -> Result<(), IcpswapFirstPlannerError> {
        // Reject a malformed quote or one that belongs to a different request.
        validate_preview(venue_id, request, preview)?;

        // With no usable oracle prices there is nothing to compare against.
        // A Rift quote reports no impact, so the oracle is its only price check.
        let Some(oracle_output) = oracle_expected_output(input, request, preview)? else {
            if venue_id == RIFT_VENUE_ID {
                return Err(IcpswapFirstPlannerError::NoViableRoute(
                    "rift quote has no price check without oracle prices".to_string(),
                ));
            }
            return Ok(());
        };
        // A zero baseline cannot express a meaningful minimum output.
        if oracle_output == Nat::from(0u8) {
            return Ok(());
        }

        // With a 250 bps limit the quote must return at least 9,750 / 10,000 of
        // the oracle-implied output. Both sides are multiplied out so the
        // decision stays in exact integer token units.
        // The venue's own price is judged, so fixed transfer fees that the quote
        // counts exactly do not read as a discount (audit L10).
        let quoted_receive = preview.market_receive.as_ref().unwrap_or(&preview.quote.receive_amount);
        let allowed_bps = BPS_DENOMINATOR - self.config.max_oracle_discount_bps;
        let actual_scaled = quoted_receive.clone() * Nat::from(BPS_DENOMINATOR);
        let minimum_scaled = oracle_output.clone() * Nat::from(allowed_bps);
        if actual_scaled >= minimum_scaled {
            return Ok(());
        }

        // Floating point only describes the rejection; the decision above was
        // already made exactly. An unrepresentable ratio reports an infinite
        // discount rather than a misleading number.
        let discount_bps = adverse_price_impact_bps(
            oracle_output.0.to_f64().unwrap_or(f64::INFINITY),
            quoted_receive.0.to_f64().unwrap_or(0.0),
        );

        Err(IcpswapFirstPlannerError::NoViableRoute(format!(
            "{venue_id} quote is {:.2} bps below oracle-implied output, exceeding the {} bps limit",
            discount_bps, self.config.max_oracle_discount_bps
        )))
    }

    /// Builds the plan, and returns `NoViableRoute` for a held row below its floor, so that the row gets a new try.
    /// A caller that knows that every venue gave a price uses `build_state_final`.
    fn build_state(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: Vec<VenueRoutePreview>,
        allocation_reason: MultiVenueAllocationReason,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        self.build_state_final(input, previews, allocation_reason, quoted_at)
            .map_err(|error| match error {
                IcpswapFirstPlannerError::NotInProfit(reason) => IcpswapFirstPlannerError::NoViableRoute(reason),
                other => other,
            })
    }

    /// Returns the combined edge of a candidate plan, after side costs, and whether it clears the floor of the row.
    fn plan_edge(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: &[VenueRoutePreview],
    ) -> Result<PlanEdge, IcpswapFirstPlannerError> {
        if let Some(unpriced) = previews
            .iter()
            .find(|preview| preview.priced_side_costs.is_none() && !preview.side_costs.is_empty())
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "{} side costs were not priced",
                unpriced.venue_id
            )));
        }
        let side_cost = previews
            .iter()
            .fold(Nat::from(0u8), |total, preview| total + side_cost_total(preview));
        let legs: Vec<VenueLegState> = previews.iter().cloned().map(preview_to_leg).collect();
        let estimated_receive = sum_leg_outputs(&legs, false)?;
        let conservative_receive = sum_leg_outputs(&legs, true)?;
        // Costs paid from other balances still come out of the liquidation's result.
        let net_receive = ChainTokenAmount::from_raw(
            conservative_receive.token.clone(),
            after_side_costs(&conservative_receive.value, &side_cost),
        );
        let combined_net_edge_bps = edge_bps(&net_receive, &input.debt_repaid)?;

        // Every quote is still held to the oracle by `validate_venue_preview`.
        // A held row uses the same floor as other rows, because its debt is already repaid.
        let required_edge_bps = self.config.required_edge_bps(input.buy_bad_debt);
        let clears_floor = meets_minimum_edge(&net_receive, &input.debt_repaid, required_edge_bps)?;
        Ok(PlanEdge {
            estimated_receive,
            conservative_receive,
            side_cost,
            net_receive,
            combined_net_edge_bps,
            required_edge_bps,
            clears_floor,
        })
    }

    /// Returns why the plan of these previews is below the floor of the row, or None when it clears it.
    fn floor_miss(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: &[VenueRoutePreview],
    ) -> Result<Option<String>, IcpswapFirstPlannerError> {
        let edge = self.plan_edge(input, previews)?;
        Ok((!edge.clears_floor).then(|| {
            format!(
                "plan has {:.2} bps edge, below required {} bps",
                edge.combined_net_edge_bps, edge.required_edge_bps
            )
        }))
    }

    // Converts selected previews into persisted legs, enforces the combined
    // conservative edge, and validates the complete execution state.
    // For a held row below its floor, it returns `NotInProfit`, which sends the row to recovery.
    fn build_state_final(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: Vec<VenueRoutePreview>,
        allocation_reason: MultiVenueAllocationReason,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let PlanEdge {
            estimated_receive,
            conservative_receive,
            side_cost,
            net_receive,
            combined_net_edge_bps,
            required_edge_bps,
            clears_floor,
        } = self.plan_edge(input, &previews)?;
        let market_outputs: Vec<_> = previews.iter().map(|preview| preview.market_receive.clone()).collect();
        let legs: Vec<VenueLegState> = previews.into_iter().map(preview_to_leg).collect();

        if !clears_floor {
            warn!(
                liq_id = %input.liquidation_id,
                debt_repaid = %input.debt_repaid.formatted(),
                collateral = %input.total_pay.formatted(),
                estimated_receive = %estimated_receive.formatted(),
                conservative_receive = %conservative_receive.formatted(),
                side_cost_receive = %ChainTokenAmount::from_raw(net_receive.token.clone(), side_cost).formatted(),
                net_receive = %net_receive.formatted(),
                edge_bps = combined_net_edge_bps,
                required_edge_bps,
                "[multi-venue] rejected plan recovery breakdown"
            );
            for (leg, market_output) in legs.iter().zip(market_outputs) {
                let quote = &leg.quote;
                let market_receive = market_output.map(|value| {
                    ChainTokenAmount::from_raw(quote.estimated_receive.token.clone(), value).formatted()
                });
                let conservative_deduction = ChainTokenAmount::from_raw(
                    quote.estimated_receive.token.clone(),
                    quote.estimated_receive.value.clone() - quote.conservative_receive.value.clone(),
                );
                warn!(
                    liq_id = %input.liquidation_id,
                    venue = %leg.venue_id,
                    route = %quote.route_id,
                    pay_amount = %quote.pay_amount.formatted(),
                    market_receive_before_fixed_fees = ?market_receive,
                    estimated_receive = %quote.estimated_receive.formatted(),
                    conservative_deduction = %conservative_deduction.formatted(),
                    conservative_receive = %quote.conservative_receive.formatted(),
                    price_impact_bps = quote.estimated_price_impact_bps,
                    "[multi-venue] rejected plan leg breakdown"
                );
                for cost in &quote.side_costs {
                    warn!(
                        liq_id = %input.liquidation_id,
                        venue = %leg.venue_id,
                        label = %cost.cost.label,
                        symbol = %cost.cost.symbol,
                        amount_raw = %cost.cost.amount,
                        decimals = cost.cost.decimals,
                        receive_equivalent = %ChainTokenAmount::from_raw(
                            net_receive.token.clone(), cost.receive_equivalent.clone()
                        ).formatted(),
                        "[multi-venue] rejected plan side cost"
                    );
                }
            }
            let reason = format!(
                "combined conservative output has {:.2} bps edge, below required {} bps",
                combined_net_edge_bps, required_edge_bps
            );
            return Err(if input.held_as_shares {
                IcpswapFirstPlannerError::NotInProfit(reason)
            } else {
                IcpswapFirstPlannerError::NoViableRoute(reason)
            });
        }

        let state = MultiVenueExecutionState {
            plan: MultiVenueExecutionPlan {
                strategy_id: ICPSWAP_FIRST_STRATEGY_ID.to_string(),
                total_pay: input.total_pay.clone(),
                receive_asset: input.receive_asset.clone(),
                debt_repaid: input.debt_repaid.clone(),
                allocation_reason,
                min_net_edge_bps: self.config.min_net_edge_bps,
                enforced_min_net_edge_bps: Some(required_edge_bps),
                estimated_receive,
                side_cost_receive: Some(ChainTokenAmount::from_raw(
                    conservative_receive.token.clone(),
                    side_cost,
                )),
                conservative_receive,
                combined_net_edge_bps,
                quoted_at,
            },
            legs,
            outcome: MultiVenueExecutionOutcome::Running,
        };
        state.validate().map_err(IcpswapFirstPlannerError::InvalidInput)?;
        Ok(state)
    }
}

/// Converts one venue's pay allocation into receive-token native units at the
/// resolved oracle prices.
///
/// The scales come from the tokens carried by the two amounts being compared:
/// `AssetId` equality ignores decimals, so reading them off the plan input could
/// silently rescale the bound.
fn oracle_expected_output(
    input: &IcpswapFirstPlanInput,
    request: &SwapRequest,
    preview: &VenueRoutePreview,
) -> Result<Option<Nat>, IcpswapFirstPlannerError> {
    let (Some(pay_price), Some(receive_price)) = (
        input.pay_reference_price_ray.as_ref(),
        input.receive_reference_price_ray.as_ref(),
    ) else {
        return Ok(None);
    };
    oracle_implied_output(
        &request.pay_amount.value,
        pay_price,
        receive_price,
        u64::from(request.pay_amount.token.decimals()),
        u64::from(preview.conservative_receive.token.decimals()),
    )
    .map(Some)
    .map_err(IcpswapFirstPlannerError::InvalidInput)
}
