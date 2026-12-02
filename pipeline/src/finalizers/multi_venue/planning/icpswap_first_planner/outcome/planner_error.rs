//! The planner error, and what ICPSwap answered before the overflow venues took the whole amount.
//! `miss_error` decides between a new try and `BelowVenueMinimum` when no venue found a route.
use thiserror::Error;

use super::cex_waterfall::OverflowMiss;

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
}

/// Returns ICPSwap's refusal text when its exact re-quote of a split leg failed. A later try can work.
pub(super) fn exact_quote_rejected(error: &IcpswapFirstPlannerError) -> String {
    format!("ICPSwap exact quote rejected ({error})")
}

/// What ICPSwap answered before the whole amount went to the overflow venues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum IcpswapEvidence {
    /// ICPSwap does not carry the pair, or it is not enabled.
    NotCarried,
    /// Every quote of the safe-amount search had a price above the impact limit, down to the search tolerance.
    NoSafeAmount,
    /// ICPSwap refused the whole amount as below its minimum. A later try cannot change it.
    BelowMinimum(String),
    /// ICPSwap gave no usable price, or its plan failed a check such as the profit floor. A later try can work.
    Unpriced(String),
}

/// Returns the planner error when the overflow venues found no route for the whole amount, with what ICPSwap answered.
/// Only a minimum from every venue ends in `BelowVenueMinimum`; a floor miss or a missing answer gets a new try.
pub(super) fn miss_error(miss: OverflowMiss, icpswap: &IcpswapEvidence) -> IcpswapFirstPlannerError {
    use IcpswapEvidence as Icpswap;
    use IcpswapFirstPlannerError::{BelowVenueMinimum, NoViableRoute};
    match (miss, icpswap) {
        // ICPSwap took no part, so the overflow venues decide.
        (OverflowMiss::BelowMinimum(summary), Icpswap::NotCarried | Icpswap::NoSafeAmount) => {
            BelowVenueMinimum(summary)
        }
        (OverflowMiss::BelowMinimum(summary), Icpswap::BelowMinimum(reason)) => {
            BelowVenueMinimum(format!("{reason}; {summary}"))
        }
        (
            OverflowMiss::BelowFloor(summary) | OverflowMiss::Inconclusive(summary),
            Icpswap::NotCarried | Icpswap::NoSafeAmount,
        ) => NoViableRoute(summary),
        (OverflowMiss::BelowMinimum(summary), Icpswap::Unpriced(reason))
        | (
            OverflowMiss::BelowFloor(summary) | OverflowMiss::Inconclusive(summary),
            Icpswap::BelowMinimum(reason) | Icpswap::Unpriced(reason),
        ) => NoViableRoute(format!("{reason}; {summary}")),
    }
}
