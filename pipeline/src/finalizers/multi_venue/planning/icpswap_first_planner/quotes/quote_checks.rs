//! Checks on venue quotes: the exact re-quote, the side cost prices, and the oracle bound on each quote.
use candid::Nat;
use liquidium_pipeline_core::types::side_cost::CYCLES_SYMBOL;
use num_traits::ToPrimitive;

use super::{
    BPS_DENOMINATOR, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError, RIFT_VENUE_ID,
    oracle_price_symbol, oracle_prices::positive_price,
};
use crate::{
    finalizers::multi_venue::{
        VenueRoutePreview,
        planning::{
            icpswap_first_planner_utils::validate_preview,
            venue_registry::{VenuePreviewOutcome, VenueQuoteBook},
        },
    },
    liquidation::{collateral_service::USD_QUOTE_CURRENCY, liquidation_math::oracle_implied_output},
    persistance::PricedSideCost,
    swappers::model::{SwapRequest, adverse_price_impact_bps},
};

/// One trillion cycles at the configured USD rate, as a RAY price.
fn cycles_price_ray(usd_per_trillion: f64) -> Result<Nat, String> {
    let nano_usd = (usd_per_trillion * 1e9).round();
    if !nano_usd.is_finite() || nano_usd <= 0.0 {
        return Err(format!("invalid cycles price {usd_per_trillion}"));
    }
    Ok(Nat::from(nano_usd as u128) * Nat::from(10u128.pow(18)))
}

impl IcpswapFirstPlanner {
    // Re-quotes one venue for an exact allocation and verifies that its state,
    // request, and assets match what the planner asked for.
    pub(super) async fn preview_exact(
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
    pub(super) async fn price_quote_book(
        &self,
        input: &IcpswapFirstPlanInput,
        mut quotes: VenueQuoteBook,
    ) -> VenueQuoteBook {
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
    pub(super) fn drop_invalid_quotes(
        &self,
        input: &IcpswapFirstPlanInput,
        mut quotes: VenueQuoteBook,
    ) -> VenueQuoteBook {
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
