//! Fallback and overflow routing: where the amount goes when ICPSwap cannot take all of it.
//! Each path ends in a built plan or in the error that `miss_error` selects.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;

use super::{
    ICPSWAP_VENUE_ID, IcpswapEvidence, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError,
    cex_waterfall::{
        OverflowMiss,
        OverflowSearch::{self, Legs, Miss},
    },
    icpswap_search::IcpswapSearch,
    planner_error::{exact_quote_rejected, miss_error},
};
use crate::{
    finalizers::multi_venue::VenueRoutePreview,
    persistance::{MultiVenueAllocationReason, MultiVenueExecutionState},
};

impl IcpswapFirstPlanner {
    // Avoids a dust overflow leg by re-quoting the full amount on ICPSwap with
    // the narrowly relaxed fallback cap. If that quote is still too expensive,
    // the full amount is sent to the best executable overflow venue.
    pub(super) async fn plan_below_minimum_remainder(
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
        if no_other_venue && let IcpswapEvidence::BelowMinimum(reason) = icpswap {
            return Err(IcpswapFirstPlannerError::BelowVenueMinimum(reason.clone()));
        }
        match self
            .ordered_overflow_previews(input, input.total_pay.value.clone(), &[])
            .await?
        {
            Legs(legs) => Ok(legs),
            Miss(miss) => Err(miss_error(miss, icpswap)),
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
    pub(super) async fn plan_overflow_only(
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
            .forced_or_ordered_overflow_previews(input, input.total_pay.value.clone(), &[])
            .await?
        {
            Legs(legs) => legs,
            Miss(miss) => return Err(miss_error(miss, &IcpswapEvidence::NotCarried)),
        };
        let reason = Self::overflow_reason(&overflow, |venue_id| MultiVenueAllocationReason::SingleVenue {
            venue_id,
        });
        self.build_state(input, overflow, reason, quoted_at)
    }

    /// Builds the plan from a candidate that includes ICPSwap. If its profit or
    /// price check rejects it, the full amount goes to the overflow venues under
    /// the same checks before the planner gives up (audit L11).
    pub(super) async fn build_or_overflow(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: Vec<VenueRoutePreview>,
        allocation_reason: MultiVenueAllocationReason,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let has_overflow = !self.overflow_venue_ids.is_empty();
        let rejected = match self.build_state(input, previews, allocation_reason, quoted_at) {
            Err(IcpswapFirstPlannerError::NoViableRoute(reason)) if has_overflow => reason,
            built => return built,
        };
        // `miss_error` puts this reason in front of what the overflow venues answered.
        let icpswap = IcpswapEvidence::Unpriced(format!("the plan with ICPSwap was rejected ({rejected})"));
        self.plan_full_overflow(input, quoted_at, icpswap).await
    }

    /// Plans the whole amount on the overflow venues, for example when ICPSwap's final exact quote cannot be used.
    /// The error of a search without a route comes from `miss_error`.
    pub(super) async fn plan_full_overflow(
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
        self.build_state(input, overflow, reason, quoted_at)
    }

    // Finds the largest safe ICPSwap leg, then either sends the remainder to
    // the best overflow venue or selects one safe full-amount venue when the
    // remainder cannot meet the overflow minimum.
    pub(super) async fn plan_split_or_fallback(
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
        // The remainder is checked against the search quote here, and against the final quote below.
        let search_prefix = [search_icpswap];
        let (icpswap_result, overflow_result) = tokio::join!(
            self.preview_exact(input, ICPSWAP_VENUE_ID, &icpswap_request),
            self.ordered_overflow_previews(input, remainder_value.clone(), &search_prefix),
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
            Legs(legs) => legs,
            // Every split with the final ICPSwap quote is below the floor, so the whole amount goes to the exchanges.
            Miss(OverflowMiss::BelowFloor(reason)) => {
                let icpswap =
                    IcpswapEvidence::Unpriced(format!("every split with ICPSwap is below the floor ({reason})"));
                return self.plan_full_overflow(input, quoted_at, icpswap).await;
            }
            // A remainder below every exchange minimum says nothing about the whole amount.
            // Thus the row takes the path of a remainder that cannot be split.
            Miss(OverflowMiss::BelowMinimum(_)) => return self.plan_below_minimum_remainder(input, quoted_at).await,
            Miss(miss) => return Err(miss.into_retry()),
        };
        let mut previews = vec![icpswap];
        previews.extend(overflow);

        self.build_or_overflow(input, previews, MultiVenueAllocationReason::PriceImpactSplit, quoted_at)
            .await
    }

    /// Returns the CEX legs of a split, checked with ICPSwap's final quote.
    /// The concurrent waterfall used the search quote, so it walks again when the final quote changes the answer.
    async fn final_remainder(
        &self,
        input: &IcpswapFirstPlanInput,
        icpswap: &VenueRoutePreview,
        remainder_value: Nat,
        first: OverflowSearch,
    ) -> Result<OverflowSearch, IcpswapFirstPlannerError> {
        let final_prefix = std::slice::from_ref(icpswap);
        match first {
            Legs(legs) => {
                let previews: Vec<VenueRoutePreview> = final_prefix.iter().chain(&legs).cloned().collect();
                if self.floor_miss(input, &previews)?.is_none() {
                    return Ok(Legs(legs));
                }
            }
            // Rechecks priced routes against the final prefix even when another venue was unavailable.
            Miss(OverflowMiss::BelowFloor(_) | OverflowMiss::Inconclusive(_)) => {}
            // Keeps minimum refusals because they do not depend on ICPSwap's quote.
            Miss(miss @ OverflowMiss::BelowMinimum(_)) => return Ok(Miss(miss)),
        }
        self.ordered_overflow_previews(input, remainder_value, final_prefix)
            .await
    }
}
