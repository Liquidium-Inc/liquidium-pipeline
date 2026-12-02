//! The ICPSwap-first planner: the planner type and the top-level flow of `plan`.
//! Each part of the flow has its own file under `icpswap_first_planner/`.
use std::sync::Arc;

use tracing::warn;

use crate::{
    finalizers::multi_venue::MultiVenueAdapter,
    persistance::{MultiVenueAllocationReason, MultiVenueExecutionState},
    price_oracle::price_oracle::PriceOracle,
};

use super::venue_registry::{VenuePreviewOutcome, VenueRegistry};

#[path = "icpswap_first_planner/quotes/cex_quotes.rs"]
mod cex_quotes;
#[path = "icpswap_first_planner/routing/cex_waterfall.rs"]
mod cex_waterfall;
#[path = "icpswap_first_planner/quotes/icpswap_search.rs"]
mod icpswap_search;
#[path = "icpswap_first_planner/quotes/oracle_prices.rs"]
mod oracle_prices;
#[path = "icpswap_first_planner/routing/order_cap.rs"]
mod order_cap;
#[path = "icpswap_first_planner/routing/overflow_refusals.rs"]
mod overflow_refusals;
#[path = "icpswap_first_planner/routing/overflow_routing.rs"]
mod overflow_routing;
#[path = "icpswap_first_planner/outcome/plan_build.rs"]
mod plan_build;
#[path = "icpswap_first_planner/input/plan_input.rs"]
mod plan_input;
#[path = "icpswap_first_planner/input/planner_config.rs"]
mod planner_config;
#[path = "icpswap_first_planner/outcome/planner_error.rs"]
mod planner_error;
#[path = "icpswap_first_planner/quotes/quote_checks.rs"]
mod quote_checks;
#[path = "icpswap_first_planner/quotes/safe_amount_search.rs"]
mod safe_amount_search;
#[path = "icpswap_first_planner/routing/test_splits.rs"]
mod test_splits;

use cex_waterfall::cex_policy_order;
pub(in crate::finalizers::multi_venue) use oracle_prices::oracle_price_symbol;
pub use plan_input::IcpswapFirstPlanInput;
pub(crate) use plan_input::reference_price_usd;
pub use planner_config::IcpswapFirstPlannerConfig;
pub(crate) use planner_config::is_valid_settlement_floor;
pub(in crate::finalizers::multi_venue) use planner_config::oracle_guard_waiver_banner;
use planner_error::IcpswapEvidence;
pub use planner_error::IcpswapFirstPlannerError;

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
}
