//! Test-only forced splits. A config setting fixes the USD amount of one venue, and the other venues take the rest.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use tracing::warn;

use super::{
    ICPSWAP_VENUE_ID, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError, KRAKEN_VENUE_ID,
    MEXC_VENUE_ID, ORACLE_GUARD_MIN_TEST_ALLOCATION_USD, cex_waterfall::OverflowSearch,
};
use crate::{
    finalizers::multi_venue::{VenueRoutePreview, planning::venue_registry::VenuePreviewOutcome},
    persistance::{MultiVenueAllocationReason, MultiVenueExecutionState},
};

/// The result of the forced MEXC and Kraken test split.
enum ForcedPair {
    /// Both legs have a quote, and their plan clears the floor.
    Quoted(Vec<VenueRoutePreview>),
    /// The pair is not used, with the reason. The ordered waterfall runs in its place.
    NotUsed(String),
}

impl IcpswapFirstPlanner {
    /// Test-only deterministic split used to exercise concurrent venue status
    /// and execution. Normal price-impact allocation remains unchanged when
    /// the override is absent.
    pub(super) async fn plan_test_fixed_icpswap_split(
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
        if icpswap_value == 0u8 {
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
        // The remainder is checked against the floor together with the ICPSwap leg, so ICPSwap is quoted first.
        let icpswap = self
            .preview_exact(icpswap_input, ICPSWAP_VENUE_ID, &icpswap_request)
            .await?;
        if !self.is_safe_icpswap(&icpswap) {
            return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                "test ICPSwap allocation impact {:.2} bps is not below {:.2} bps",
                icpswap.quote.estimated_price_impact_bps,
                self.icpswap_limit_bps(&icpswap)
            )));
        }
        let overflow = match self
            .forced_or_ordered_overflow_previews(input, remainder_value, std::slice::from_ref(&icpswap))
            .await?
        {
            OverflowSearch::Legs(legs) => legs,
            OverflowSearch::Miss(miss) => return Err(miss.into_retry()),
        };
        let mut previews = vec![icpswap];
        previews.extend(overflow);

        self.build_state(input, previews, MultiVenueAllocationReason::PriceImpactSplit, quoted_at)
    }

    /// Test-only split without Kraken: MEXC takes the fixed USD amount and
    /// ICPSwap takes the rest. `None` lets the normal plan run, because a test
    /// setting must never fail a plan.
    pub(super) async fn plan_test_fixed_mexc_split(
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

    /// The CEX legs of a forced test split, or the waterfall when the split
    /// cannot be shaped. A test setting must never fail a plan.
    pub(super) async fn forced_or_ordered_overflow_previews(
        &self,
        input: &IcpswapFirstPlanInput,
        cex_value: Nat,
        prefix: &[VenueRoutePreview],
    ) -> Result<OverflowSearch, IcpswapFirstPlannerError> {
        if let Some(mexc_target_usd) = self.config.mexc_test_allocation_usd {
            match self.forced_cex_pair(input, &cex_value, prefix, mexc_target_usd).await? {
                ForcedPair::Quoted(pair) => return Ok(OverflowSearch::Legs(pair)),
                // Loudly, because the run does not test the split it was configured for.
                ForcedPair::NotUsed(why) => warn!(
                    "[multi-venue] liq_id={} forced CEX split {why}; the ordered CEX waterfall runs",
                    input.liquidation_id
                ),
            }
        }
        self.ordered_overflow_previews(input, cex_value, prefix).await
    }

    /// Returns the forced pair: MEXC takes the fixed USD amount and Kraken takes the rest.
    /// Returns the reason when the pair cannot be shaped, cannot be quoted, or is below the floor.
    async fn forced_cex_pair(
        &self,
        input: &IcpswapFirstPlanInput,
        cex_value: &Nat,
        prefix: &[VenueRoutePreview],
        mexc_target_usd: f64,
    ) -> Result<ForcedPair, IcpswapFirstPlannerError> {
        // Without Kraken the MEXC test leg splits against ICPSwap, which cannot take this amount.
        if !self.venues.contains(KRAKEN_VENUE_ID) {
            return Ok(ForcedPair::NotUsed("skipped: Kraken is not enabled".to_string()));
        }
        let Some(reference_price) = input.pay_reference_price_usd else {
            return Ok(ForcedPair::NotUsed(
                "skipped: no collateral reference price".to_string(),
            ));
        };
        let mexc_value =
            ChainTokenAmount::from_formatted(input.total_pay.token.clone(), mexc_target_usd / reference_price).value;
        if mexc_value == 0u8 || mexc_value >= *cex_value {
            return Ok(ForcedPair::NotUsed(format!(
                "skipped: ${mexc_target_usd:.2} to MEXC leaves no Kraken remainder"
            )));
        }
        warn!(
            "[multi-venue] liq_id={} TEST-ONLY forced CEX split: ${mexc_target_usd:.2} to MEXC, remainder to Kraken",
            input.liquidation_id
        );
        let kraken_value = cex_value.clone() - mexc_value.clone();
        let mexc = match self.preview_safe_cex(input, MEXC_VENUE_ID, mexc_value).await {
            Ok(mexc) => mexc,
            Err(error) => {
                return Ok(ForcedPair::NotUsed(format!(
                    "abandoned: {MEXC_VENUE_ID} could not quote its forced ${mexc_target_usd:.2} leg ({error})"
                )));
            }
        };
        let kraken = match self.preview_safe_cex(input, KRAKEN_VENUE_ID, kraken_value).await {
            Ok(kraken) => kraken,
            Err(error) => {
                return Ok(ForcedPair::NotUsed(format!(
                    "abandoned: {KRAKEN_VENUE_ID} could not quote its remainder ({error})"
                )));
            }
        };
        // The forced pair is held to the same floor as every other plan.
        Ok(
            match self.candidate_floor_miss(input, prefix, std::slice::from_ref(&mexc), &kraken)? {
                None => ForcedPair::Quoted(vec![mexc, kraken]),
                Some(miss) => ForcedPair::NotUsed(format!("abandoned: the forced pair {miss}")),
            },
        )
    }

    /// An exact exchange quote that meets the CEX minimum and the impact
    /// ceiling, or the reason it does not.
    pub(super) async fn preview_safe_cex(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
    ) -> Result<VenueRoutePreview, IcpswapFirstPlannerError> {
        let pay_amount = ChainTokenAmount::from_raw(input.total_pay.token.clone(), pay_value.clone());
        if !input.meets_cex_minimum(&pay_amount, self.config.cex_min_exec_usd) {
            return Err(IcpswapFirstPlannerError::BelowVenueMinimum(format!(
                "{venue_id} amount is below its minimum (${:.2} execution minimum)",
                self.config.cex_min_exec_usd
            )));
        }
        let preview = match self.preview_cex(input, venue_id, pay_value).await? {
            VenuePreviewOutcome::Quoted(preview) => preview,
            VenuePreviewOutcome::BelowMinimum(reason) => {
                return Err(IcpswapFirstPlannerError::BelowVenueMinimum(reason));
            }
            VenuePreviewOutcome::Unavailable(error) | VenuePreviewOutcome::Invalid(error) => {
                return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                    "{venue_id} preview failed: {error}"
                )));
            }
        };
        if !self.is_safe_cex(&preview) {
            return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                "{venue_id} quote impact {:.2} bps exceeds {:.2} bps",
                preview.quote.estimated_price_impact_bps, self.config.max_cex_price_impact_bps
            )));
        }
        Ok(preview)
    }
}
