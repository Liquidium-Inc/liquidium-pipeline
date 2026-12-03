//! Why the exchanges found no route: the refusal of one venue, and the miss that the refusals add up to.
use super::IcpswapFirstPlannerError;
use crate::finalizers::multi_venue::VenueRoutePreview;

/// What the search of the exchanges found for one amount.
pub(super) enum OverflowSearch {
    /// The CEX legs of a plan that takes the whole amount and clears the floor.
    Legs(Vec<VenueRoutePreview>),
    /// No route, with the reason.
    Miss(OverflowMiss),
}

/// One venue's answer when it is asked for a whole amount.
pub(super) enum VenueAnswer<T> {
    /// The venue takes the amount, with what it quoted.
    Taken(T),
    /// The venue does not take the amount, with the reason.
    Refused(Refusal),
}

/// Why one exchange did not take its share.
pub(super) struct Refusal {
    pub(super) reason: String,
    pub(super) kind: RefusalKind,
}

impl Refusal {
    /// Returns a refusal whose reason starts with the venue name in upper case, for example `MEXC unavailable`.
    pub(super) fn of(venue_id: &str, why: impl std::fmt::Display, kind: RefusalKind) -> Self {
        Self {
            reason: format!("{} {why}", venue_id.to_uppercase()),
            kind,
        }
    }
}

/// What a refusal says about a later try.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RefusalKind {
    /// The amount is below the venue minimum. The amount alone decides this, so a retry cannot change it.
    Minimum,
    /// The amount is above the Rift order cap. The config decides this, so a retry cannot change it.
    OrderCap,
    /// The venue quoted, but the plan with its quote is below the profit floor.
    BelowFloor,
    /// An outage, a rejected quote, a thin book or a missing price. A later try can work.
    Transient,
}

/// Why the waterfall found no CEX route for its amount.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum OverflowMiss {
    /// Every exchange that answered refused the amount as below its minimum.
    BelowMinimum(String),
    /// Every exchange answered for the whole amount, and at least one plan was below the floor.
    /// The price can change, so the row gets a new try.
    BelowFloor(String),
    /// At least one exchange gave no usable answer, so a later try can find a route.
    Inconclusive(String),
}

impl OverflowMiss {
    /// Returns a retry for a miss of a part of the amount.
    /// A minimum of a part does not prove that the whole amount is too small for every venue.
    pub(super) fn into_retry(self) -> IcpswapFirstPlannerError {
        let (OverflowMiss::BelowMinimum(summary)
        | OverflowMiss::BelowFloor(summary)
        | OverflowMiss::Inconclusive(summary)) = self;
        IcpswapFirstPlannerError::NoViableRoute(summary)
    }
}

/// Returns the miss from the answer of each carrying venue for the whole amount.
/// An order cap supports a floor miss, but alone it does not prove that no route exists.
pub(super) fn overflow_miss(answers: &[RefusalKind], summary: String) -> OverflowMiss {
    if answers.is_empty() || answers.contains(&RefusalKind::Transient) {
        OverflowMiss::Inconclusive(summary)
    } else if answers.contains(&RefusalKind::BelowFloor) {
        OverflowMiss::BelowFloor(summary)
    } else if answers.iter().all(|kind| *kind == RefusalKind::Minimum) {
        OverflowMiss::BelowMinimum(summary)
    } else {
        OverflowMiss::Inconclusive(summary)
    }
}

/// Returns the reason of every refusal, and a note for each venue that does not carry the pair.
pub(super) fn refusal_summary(refusals: &[Refusal], absent: &[&String]) -> String {
    refusals
        .iter()
        .map(|refusal| refusal.reason.clone())
        .chain(
            absent
                .iter()
                .map(|venue_id| format!("{} does not carry this pair", venue_id.to_uppercase())),
        )
        .collect::<Vec<_>>()
        .join("; ")
}
