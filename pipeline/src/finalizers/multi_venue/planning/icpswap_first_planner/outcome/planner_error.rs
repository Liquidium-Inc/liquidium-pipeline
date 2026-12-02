//! The planner error, and what ICPSwap answered before the overflow venues took the whole amount.
//! `miss_error` decides between a new try and the recovery account when no venue found a route.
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
    /// Collateral that the bot held as supply shares would swap below its floor.
    /// The caller moves it to the recovery account and does not try again.
    #[error("held collateral is below its swap floor: {0}")]
    NotInProfit(String),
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
    /// The ICPSwap plan has a price, but it is below the profit floor.
    BelowFloor(String),
    /// ICPSwap gave no usable price, or its plan failed another check. A later try can work.
    Unpriced(String),
}

/// Returns the planner error when the overflow venues found no route, with what ICPSwap answered.
/// It returns `NotInProfit` only for a held row when every venue answered conclusively,
/// and at least one plan was below the floor.
pub(super) fn miss_error(miss: OverflowMiss, icpswap: &IcpswapEvidence, held: bool) -> IcpswapFirstPlannerError {
    use IcpswapEvidence as Icpswap;
    use IcpswapFirstPlannerError::{BelowVenueMinimum, NoViableRoute, NotInProfit};
    let error = match (miss, icpswap) {
        // ICPSwap took no part, so the overflow venues decide.
        (OverflowMiss::BelowFloor(summary), Icpswap::NotCarried | Icpswap::NoSafeAmount) => NotInProfit(summary),
        (miss, Icpswap::NotCarried | Icpswap::NoSafeAmount) => miss.into_error(),
        (OverflowMiss::BelowFloor(summary), Icpswap::BelowMinimum(reason) | Icpswap::BelowFloor(reason))
        | (OverflowMiss::BelowMinimum(summary), Icpswap::BelowFloor(reason)) => {
            NotInProfit(format!("{reason}; {summary}"))
        }
        (OverflowMiss::BelowMinimum(summary), Icpswap::BelowMinimum(reason)) => {
            BelowVenueMinimum(format!("{reason}; {summary}"))
        }
        (OverflowMiss::Inconclusive(summary), Icpswap::BelowMinimum(reason) | Icpswap::BelowFloor(reason))
        | (
            OverflowMiss::BelowFloor(summary)
            | OverflowMiss::BelowMinimum(summary)
            | OverflowMiss::Inconclusive(summary),
            Icpswap::Unpriced(reason),
        ) => NoViableRoute(format!("{reason}; {summary}")),
    };
    // Only held collateral leaves the swap path for its price.
    match error {
        NotInProfit(reason) if !held => NoViableRoute(reason),
        other => other,
    }
}
