//! The search for the largest ICPSwap amount within the price-impact limit, and the limits that a quote answers to.
use super::{ICPSWAP_VENUE_ID, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError};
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
    /// Searches the largest amount whose confirmed ICPSwap impact is strictly below the configured limit.
    pub(super) async fn search_safe_icpswap(
        &self,
        input: &IcpswapFirstPlanInput,
    ) -> Result<IcpswapSearch, IcpswapFirstPlannerError> {
        let search = self
            .search_safe_amount(input, ICPSWAP_VENUE_ID, input.total_pay.value.clone(), |preview| {
                self.is_safe_icpswap(preview)
            })
            .await;
        // A failed quote may hide a safe amount, so without a safe amount the result is `Unpriced`.
        Ok(match (search.last_safe, search.failure) {
            (Some(preview), _) => IcpswapSearch::Safe(Box::new(preview)),
            (None, Some(error)) => IcpswapSearch::Unpriced(format!("ICPSwap safe-amount search failed ({error})")),
            (None, None) if search.reached_tolerance => IcpswapSearch::NoSafeAmount,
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
