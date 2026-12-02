//! Exchange quotes for an exact amount: the impact ceiling, the profit floor of a candidate, and the safe-part search.
use candid::Nat;

use super::{IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError};
use crate::finalizers::multi_venue::{VenueRoutePreview, planning::venue_registry::VenuePreviewOutcome};

/// One venue's answer to a quote request for an exact amount.
pub(super) enum CexQuote {
    /// A quote within the impact ceiling, or any quote when the ceiling does not apply.
    Safe(VenueRoutePreview),
    /// A quote above the impact ceiling: the book is too thin for this amount.
    OverCeiling(VenueRoutePreview),
    /// The venue refused the amount as below its minimum.
    BelowMinimum(String),
    /// The venue gave no usable quote. The text says why, without the venue name.
    Failed(String),
}

impl IcpswapFirstPlanner {
    /// Asks one venue for an exact amount, and sorts its answer by the impact ceiling.
    pub(super) async fn cex_quote(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
        ceiling_applies: bool,
    ) -> Result<CexQuote, IcpswapFirstPlannerError> {
        Ok(match self.preview_cex(input, venue_id, pay_value).await? {
            VenuePreviewOutcome::Quoted(preview) if !ceiling_applies || self.is_safe_cex(&preview) => {
                CexQuote::Safe(preview)
            }
            VenuePreviewOutcome::Quoted(preview) => CexQuote::OverCeiling(preview),
            VenuePreviewOutcome::BelowMinimum(reason) => CexQuote::BelowMinimum(reason),
            VenuePreviewOutcome::Unavailable(error) => CexQuote::Failed(format!("unavailable ({error})")),
            VenuePreviewOutcome::Invalid(error) => CexQuote::Failed(format!("quote rejected ({error})")),
        })
    }

    /// Returns the text of a quote that the impact ceiling refuses.
    pub(super) fn over_ceiling_text(&self, preview: &VenueRoutePreview) -> String {
        format!(
            "quote impact {:.2} bps exceeds {:.2} bps",
            preview.quote.estimated_price_impact_bps, self.config.max_cex_price_impact_bps
        )
    }

    /// Returns why the plan of the prefix, the legs and the candidate is below the floor, or None when it clears it.
    pub(super) fn candidate_floor_miss(
        &self,
        input: &IcpswapFirstPlanInput,
        prefix: &[VenueRoutePreview],
        legs: &[VenueRoutePreview],
        candidate: &VenueRoutePreview,
    ) -> Result<Option<String>, IcpswapFirstPlannerError> {
        let previews: Vec<VenueRoutePreview> = prefix
            .iter()
            .chain(legs)
            .chain(std::iter::once(candidate))
            .cloned()
            .collect();
        self.floor_miss(input, &previews)
    }

    /// False only when the venue is registered and can never carry this pair, whatever the amount.
    pub(super) fn carries(&self, input: &IcpswapFirstPlanInput, venue_id: &str, pay_value: &Nat) -> bool {
        self.venues
            .adapter(venue_id)
            .is_none_or(|adapter| adapter.carries(&input.request_for(venue_id, pay_value.clone())))
    }

    /// One exchange's answer for an exact amount, after its amount check and
    /// the quote guard.
    pub(super) async fn preview_cex(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
    ) -> Result<VenuePreviewOutcome, IcpswapFirstPlannerError> {
        let context = input.planning_context();
        let quotes = self
            .venues
            .preview_venues(&context, &[venue_id.to_string()], |venue_id| {
                input.request_for(venue_id, pay_value.clone())
            })
            .await
            .map_err(IcpswapFirstPlannerError::InvalidInput)?;
        let quotes = self.drop_invalid_quotes(input, quotes);
        self.price_quote_book(input, quotes)
            .await
            .into_previews()
            .into_iter()
            .find(|preview| preview.venue_id == venue_id)
            .map(|preview| preview.outcome)
            .ok_or_else(|| IcpswapFirstPlannerError::InvalidInput(format!("{venue_id} preview is missing")))
    }

    /// Searches the largest allocation that one exchange quotes within the ceiling.
    /// A quote failure counts as unsafe, and a result below the CEX minimum is no leg.
    pub(super) async fn search_safe_cex_allocation(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
    ) -> Result<Option<VenueRoutePreview>, IcpswapFirstPlannerError> {
        let search = self
            .search_safe_amount(input, venue_id, pay_value, |preview| self.is_safe_cex(preview))
            .await;
        Ok(search
            .last_safe
            .filter(|preview| input.meets_cex_minimum(&preview.request.pay_amount, self.config.cex_min_exec_usd)))
    }

    /// The ceiling is inclusive: a quote exactly at it is safe.
    pub(super) fn is_safe_cex(&self, preview: &VenueRoutePreview) -> bool {
        preview.quote.estimated_price_impact_bps <= self.config.max_cex_price_impact_bps
    }
}
