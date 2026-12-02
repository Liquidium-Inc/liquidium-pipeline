//! The search for the largest ICPSwap amount within the price-impact limit, and the limits that a quote answers to.
use std::cmp::max;

use candid::Nat;

use super::{BPS_DENOMINATOR, ICPSWAP_VENUE_ID, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError};
use crate::finalizers::multi_venue::VenueRoutePreview;

/// What the search for a safe ICPSwap amount found.
pub(super) enum IcpswapSearch {
    /// The quote of the largest amount within the impact limit.
    Safe(Box<VenueRoutePreview>),
    /// Every quote of the search had a price above the limit, down to the search tolerance.
    NoSafeAmount,
    /// A quote failed, or the search stopped before its tolerance. A later try can find a safe amount.
    Unpriced(String),
}

impl IcpswapFirstPlanner {
    // Binary-searches for the largest amount whose confirmed ICPSwap impact
    // remains strictly below the configured limit. Quote failures are unsafe.
    pub(super) async fn search_safe_icpswap(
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

    // The threshold is strict: exactly 100 bps is not below a 100 bps limit.
    /// The limit a quote answers to. A route over several pools has its own,
    /// because every pool on the way adds its fee and its slippage.
    pub(super) fn icpswap_limit_bps(&self, preview: &VenueRoutePreview) -> f64 {
        if preview.quote.legs.len() > 1 {
            self.config.max_route_cost_bps
        } else {
            self.config.max_price_impact_bps
        }
    }

    pub(super) fn is_safe_icpswap(&self, preview: &VenueRoutePreview) -> bool {
        preview.quote.estimated_price_impact_bps < self.icpswap_limit_bps(preview)
    }

    // This relaxed cap applies only when the overflow remainder cannot meet
    // its venue minimum. "Up to" is inclusive at exactly the configured cap.
    pub(super) fn is_safe_dust_fallback_icpswap(&self, preview: &VenueRoutePreview) -> bool {
        preview.quote.estimated_price_impact_bps
            <= self
                .config
                .dust_fallback_max_price_impact_bps
                .max(self.icpswap_limit_bps(preview))
    }
}
