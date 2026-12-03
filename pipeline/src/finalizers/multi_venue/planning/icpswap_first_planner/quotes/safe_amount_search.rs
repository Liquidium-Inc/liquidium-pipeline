//! The binary search for the largest amount of one venue whose quote passes a safety check.
use std::cmp::max;

use candid::Nat;

use super::{BPS_DENOMINATOR, IcpswapFirstPlanInput, IcpswapFirstPlanner};
use crate::finalizers::multi_venue::VenueRoutePreview;

/// What the search for the largest safe amount found.
pub(super) struct SafeAmountSearch {
    /// The quote of the largest amount that was confirmed safe, if any.
    pub(super) last_safe: Option<VenueRoutePreview>,
    /// The first quote failure of the search. A failed amount may have been safe.
    pub(super) failure: Option<String>,
    /// True when the search closed in on its tolerance, and not only ran out of iterations.
    pub(super) reached_tolerance: bool,
}

impl IcpswapFirstPlanner {
    /// Binary-searches the largest amount up to `pay_value` whose quote from `venue_id` passes `is_safe`.
    /// An unsafe quote and a failed quote both move the search to smaller amounts.
    pub(super) async fn search_safe_amount(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
        is_safe: impl Fn(&VenueRoutePreview) -> bool,
    ) -> SafeAmountSearch {
        // `lower` is always zero or an amount backed by a confirmed safe quote.
        // `upper` is the smallest amount known to be unsafe or unquotable, and it is never returned.
        let mut lower = Nat::from(0u8);
        let mut upper = pay_value.clone();

        // Searching more precisely than one ledger fee is not executable, and
        // one ten-thousandth of the amount caps the allocation error at one basis point.
        let proportional_tolerance = pay_value / Nat::from(BPS_DENOMINATOR);
        let tolerance = max(Nat::from(1u8), max(input.total_pay.token.fee(), proportional_tolerance));

        // The whole quote is kept, so the result is always backed by a confirmed safe quote.
        let mut last_safe = None;
        let mut failure: Option<String> = None;

        for _ in 0..self.config.max_search_iterations {
            if upper.clone() - lower.clone() <= tolerance {
                break;
            }
            // The equality guard stops a loop that makes no progress when the division rounds to a bound.
            let midpoint = (lower.clone() + upper.clone()) / Nat::from(2u8);
            if midpoint == lower || midpoint == upper {
                break;
            }
            let request = input.request_for(venue_id, midpoint.clone());
            match self.preview_exact(input, venue_id, &request).await {
                // A safe midpoint: keep its quote and search higher.
                Ok(preview) if is_safe(&preview) => {
                    lower = midpoint;
                    last_safe = Some(preview);
                }
                // An unsafe midpoint is not confirmed safe, so the search continues below it.
                Ok(_) => upper = midpoint,
                Err(error) => {
                    failure.get_or_insert_with(|| error.to_string());
                    upper = midpoint;
                }
            }
        }

        SafeAmountSearch {
            last_safe,
            failure,
            reached_tolerance: upper - lower <= tolerance,
        }
    }
}
