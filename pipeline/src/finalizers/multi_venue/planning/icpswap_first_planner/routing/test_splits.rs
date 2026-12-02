//! Test-only forced splits. A config setting fixes the USD amount of one venue, and the other venues take the rest.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use tracing::warn;

use super::{
    ICPSWAP_VENUE_ID, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError, MEXC_VENUE_ID,
    ORACLE_GUARD_MIN_TEST_ALLOCATION_USD, cex_waterfall::OverflowMiss, plan_build::HeldBelowFloor,
};
use crate::persistance::{MultiVenueAllocationReason, MultiVenueExecutionState};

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

        self.build_state(
            input,
            previews,
            MultiVenueAllocationReason::PriceImpactSplit,
            quoted_at,
            HeldBelowFloor::Retry,
        )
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
                HeldBelowFloor::Retry,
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
}
