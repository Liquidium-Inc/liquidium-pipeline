//! The Rift order cap: the most that one order may carry, and the slice that a venue is asked for.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;

use super::{
    IcpswapFirstPlanInput, IcpswapFirstPlanner, RIFT_VENUE_ID,
    overflow_refusals::{Refusal, RefusalKind},
};

impl IcpswapFirstPlanner {
    /// Returns the refusal of an amount above the Rift order cap.
    pub(super) fn order_cap_refusal(&self, venue_id: &str) -> Refusal {
        let why = format!("amount exceeds its order cap of ${:.0}", self.config.rift_max_order_usd);
        Refusal::of(venue_id, why, RefusalKind::OrderCap)
    }

    /// The most one order at this venue may carry, in pay units at the oracle
    /// price. Only Rift has a cap. Without a price the cap cannot be sized, so
    /// Rift refuses: an order with no bound is worse than no Rift leg.
    fn venue_order_cap(&self, input: &IcpswapFirstPlanInput, venue_id: &str) -> Result<Option<Nat>, Refusal> {
        if venue_id != RIFT_VENUE_ID {
            return Ok(None);
        }
        let cap_usd = self.config.rift_max_order_usd;
        match input.pay_reference_price_usd {
            Some(price) if price.is_finite() && price > 0.0 && cap_usd.is_finite() && cap_usd > 0.0 => Ok(Some(
                ChainTokenAmount::from_formatted(input.total_pay.token.clone(), cap_usd / price).value,
            )),
            _ => Err(Refusal::of(
                venue_id,
                "order cap cannot be sized without a reference price",
                RefusalKind::Transient,
            )),
        }
    }

    /// The amount one venue is asked for: all of `remainder`, or its order cap.
    /// The last venue cannot pass an excess on, so it refuses instead.
    pub(super) fn venue_slice(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        is_last: bool,
        remainder: &Nat,
    ) -> Result<Nat, Refusal> {
        match self.venue_order_cap(input, venue_id)? {
            Some(cap) if cap < *remainder => {
                if is_last {
                    return Err(self.order_cap_refusal(venue_id));
                }
                let left = remainder.clone() - cap.clone();
                let left_amount = ChainTokenAmount::from_raw(input.total_pay.token.clone(), left);
                // A dust leftover is never a leg, so the cap gives way by that much.
                if input.meets_cex_minimum(&left_amount, self.config.cex_min_exec_usd) {
                    Ok(cap)
                } else {
                    Ok(remainder.clone())
                }
            }
            _ => Ok(remainder.clone()),
        }
    }
}
