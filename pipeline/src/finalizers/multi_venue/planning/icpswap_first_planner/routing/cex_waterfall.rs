//! The CEX side of a plan is an ordered waterfall: each exchange takes what it
//! can quote within the CEX impact ceiling, and the next one takes the rest.
//! A forced test split replaces the waterfall only when its setting is present.
use std::cmp::max;

use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use tracing::{info, warn};

use super::{
    BPS_DENOMINATOR, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError, KRAKEN_VENUE_ID,
    MEXC_VENUE_ID, RIFT_VENUE_ID,
};
use crate::finalizers::multi_venue::{VenueRoutePreview, planning::venue_registry::VenuePreviewOutcome};

/// The order the overflow venues are asked in: MEXC, then Rift when MEXC's
/// book is thin, then Kraken. A venue outside it follows in registry order.
const CEX_POLICY_ORDER: [&str; 3] = [MEXC_VENUE_ID, RIFT_VENUE_ID, KRAKEN_VENUE_ID];

/// Sorts the overflow venues into policy order. The sort is stable, so venues
/// the policy does not name keep their registry order.
pub(super) fn cex_policy_order(mut venue_ids: Vec<String>) -> Vec<String> {
    venue_ids.sort_by_key(|venue_id| {
        CEX_POLICY_ORDER
            .iter()
            .position(|policy_id| policy_id == venue_id)
            .unwrap_or(CEX_POLICY_ORDER.len())
    });
    venue_ids
}

/// Why one exchange did not take its share.
struct Refusal {
    reason: String,
    kind: RefusalKind,
}

/// What a refusal says about a later try.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefusalKind {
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
fn overflow_miss(answers: &[RefusalKind], summary: String) -> OverflowMiss {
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
fn refusal_summary(refusals: &[Refusal], absent: &[&String]) -> String {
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

/// One venue's answer to a quote request for an exact amount.
enum CexQuote {
    /// A quote within the impact ceiling, or any quote when the ceiling does not apply.
    Safe(VenueRoutePreview),
    /// A quote above the impact ceiling: the book is too thin for this amount.
    OverCeiling(VenueRoutePreview),
    /// The venue refused the amount as below its minimum.
    BelowMinimum(String),
    /// The venue gave no usable quote. The text says why, without the venue name.
    Failed(String),
}

/// What one step of the walk decided.
enum Step {
    /// The legs take the whole amount and their plan clears the floor.
    Done(Vec<VenueRoutePreview>),
    /// No complete plan yet, so the walk goes on to the next venue.
    Next,
}

/// The books of one walk down the waterfall: what is taken, what is left, and what each venue answered.
struct Walk<'a> {
    /// The legs that the plan already has before the exchanges, for example the ICPSwap leg.
    prefix: &'a [VenueRoutePreview],
    /// The amount that the exchanges must take in total.
    whole: Nat,
    /// The part of `whole` that no leg has taken yet.
    remainder: Nat,
    legs: Vec<VenueRoutePreview>,
    /// The pay amount of a thin-book partial or a capped slice that is still the last leg.
    /// It gives way when the next venue can only take the amount together with it.
    open_partial: Option<Nat>,
    refusals: Vec<Refusal>,
    /// The answer of each venue for the whole amount. The search is conclusive only with one from every venue.
    answers: Vec<(String, RefusalKind)>,
}

impl<'a> Walk<'a> {
    fn new(prefix: &'a [VenueRoutePreview], whole: Nat) -> Self {
        Self {
            prefix,
            remainder: whole.clone(),
            whole,
            legs: Vec::new(),
            open_partial: None,
            refusals: Vec::new(),
            answers: Vec::new(),
        }
    }

    /// True when a venue already answered for the whole amount.
    fn answered(&self, venue_id: &str) -> bool {
        self.answers.iter().any(|(answered, _)| answered == venue_id)
    }

    /// Records the answer of a venue for the whole amount, once.
    fn answer(&mut self, venue_id: &str, kind: RefusalKind) {
        if !self.answered(venue_id) {
            self.answers.push((venue_id.to_string(), kind));
        }
    }

    /// Records a refusal. With `for_whole`, it is also the venue's answer for the whole amount.
    fn refuse(&mut self, venue_id: &str, refusal: Refusal, for_whole: bool) {
        if for_whole {
            self.answer(venue_id, refusal.kind);
        }
        self.refusals.push(refusal);
    }

    /// Adds a leg that takes only a part, and keeps it open for the next venue.
    fn take_partial(&mut self, partial: VenueRoutePreview) {
        let taken = partial.request.pay_amount.value.clone();
        self.remainder -= taken.clone();
        self.open_partial = Some(taken);
        self.legs.push(partial);
    }

    /// Returns the legs without the open partial, which is the last leg.
    fn legs_before_open_partial(&self) -> &[VenueRoutePreview] {
        &self.legs[..self.legs.len() - 1]
    }

    /// Returns the miss of a walk that found no plan.
    fn into_miss(self, absent: &[&String]) -> OverflowMiss {
        let kinds: Vec<RefusalKind> = self.answers.iter().map(|(_, kind)| *kind).collect();
        overflow_miss(&kinds, refusal_summary(&self.refusals, absent))
    }
}

impl IcpswapFirstPlanner {
    /// Allocates one CEX amount in policy order. With one exchange enabled the
    /// ceiling does not apply, so the plan accepts what that exchange quotes.
    /// It takes only a candidate whose plan, together with the `prefix` legs, clears the profit floor.
    pub(super) async fn ordered_overflow_previews(
        &self,
        input: &IcpswapFirstPlanInput,
        pay_value: Nat,
        prefix: &[VenueRoutePreview],
    ) -> Result<Result<Vec<VenueRoutePreview>, OverflowMiss>, IcpswapFirstPlannerError> {
        if self.overflow_venue_ids.is_empty() {
            return Ok(Err(OverflowMiss::Inconclusive(
                "no enabled venue can accept this collateral asset".to_string(),
            )));
        }
        // Dust never reaches an exchange: fixed fees would make a fair quote
        // read as an oracle failure, and no exchange executes it anyway.
        let pay_amount = ChainTokenAmount::from_raw(input.total_pay.token.clone(), pay_value.clone());
        if !input.meets_cex_minimum(&pay_amount, self.config.cex_min_exec_usd) {
            let summary = self
                .overflow_venue_ids
                .iter()
                .map(|venue_id| format!("{} amount is below its minimum", venue_id.to_uppercase()))
                .collect::<Vec<_>>()
                .join("; ");
            return Ok(Err(OverflowMiss::BelowMinimum(summary)));
        }
        // A venue that can never carry the pair is no second exchange: it must
        // not switch the ceiling on, and it has no quote to give.
        let (venue_ids, absent): (Vec<&String>, Vec<&String>) = self
            .overflow_venue_ids
            .iter()
            .partition(|venue_id| self.carries(input, venue_id, &pay_value));
        let ceiling_applies = venue_ids.len() > 1;
        let mut walk = Walk::new(prefix, pay_value);

        // First pass: each venue takes what it can of the remainder, in policy order.
        for (index, venue_id) in venue_ids.iter().enumerate() {
            let is_last = index + 1 == venue_ids.len();
            let step = self
                .walk_venue(input, &mut walk, venue_id, is_last, ceiling_applies)
                .await?;
            if let Step::Done(legs) = step {
                return Ok(Ok(legs));
            }
        }
        // Second pass: a venue that answered only for a part is asked alone for the whole amount.
        // The first venue that clears the floor takes it.
        for venue_id in &venue_ids {
            if walk.answered(venue_id) {
                continue;
            }
            match self.quote_alone(input, venue_id, &walk, ceiling_applies).await? {
                Ok(preview) => return Ok(Ok(vec![preview])),
                Err(refusal) => walk.refuse(venue_id, refusal, true),
            }
        }
        // Only an amount every exchange refused as too small is a dead end; an
        // outage, a thin book or a price can clear by the next cycle (audit L17).
        Ok(Err(walk.into_miss(&absent)))
    }

    /// Asks one venue for its slice of the remainder, and applies its answer to the walk.
    async fn walk_venue(
        &self,
        input: &IcpswapFirstPlanInput,
        walk: &mut Walk<'_>,
        venue_id: &str,
        is_last: bool,
        ceiling_applies: bool,
    ) -> Result<Step, IcpswapFirstPlannerError> {
        let venue = venue_id.to_uppercase();
        let slice = match self.venue_slice(input, venue_id, is_last, &walk.remainder) {
            Ok(slice) => slice,
            Err(refusal) => {
                // The cap and a missing price refuse every larger amount too.
                walk.refuse(venue_id, refusal, true);
                return Ok(Step::Next);
            }
        };
        let capped = slice != walk.remainder;
        // Without earlier legs, the answer for this slice is the venue's answer for the whole amount.
        let for_whole = slice == walk.whole;
        match self.cex_quote(input, venue_id, slice.clone(), ceiling_applies).await? {
            // A capped slice is a partial leg: the next venue takes the rest.
            CexQuote::Safe(preview) if capped => {
                walk.take_partial(preview);
                Ok(Step::Next)
            }
            CexQuote::Safe(preview) => {
                let Some(miss) = self.candidate_floor_miss(input, walk.prefix, &walk.legs, &preview)? else {
                    walk.legs.push(preview);
                    return Ok(Step::Done(std::mem::take(&mut walk.legs)));
                };
                // The earlier legs stay, so a later venue can still take the same remainder.
                let refusal = Refusal {
                    reason: format!("{venue} {miss}"),
                    kind: RefusalKind::BelowFloor,
                };
                walk.refuse(venue_id, refusal, for_whole);
                Ok(Step::Next)
            }
            CexQuote::OverCeiling(preview) => {
                self.on_thin_book(input, walk, venue_id, preview, slice, is_last, for_whole)
                    .await
            }
            CexQuote::BelowMinimum(reason) => {
                self.on_below_minimum(input, walk, venue_id, reason, is_last, for_whole, ceiling_applies)
                    .await
            }
            CexQuote::Failed(why) => {
                let refusal = Refusal {
                    reason: format!("{venue} {why}"),
                    kind: RefusalKind::Transient,
                };
                walk.refuse(venue_id, refusal, for_whole);
                Ok(Step::Next)
            }
        }
    }

    /// Handles a quote above the impact ceiling: the venue takes the largest safe part, when it has one.
    #[allow(clippy::too_many_arguments)]
    async fn on_thin_book(
        &self,
        input: &IcpswapFirstPlanInput,
        walk: &mut Walk<'_>,
        venue_id: &str,
        preview: VenueRoutePreview,
        slice: Nat,
        is_last: bool,
        for_whole: bool,
    ) -> Result<Step, IcpswapFirstPlannerError> {
        let mut reason = format!(
            "{venue_id} quote impact {:.2} bps exceeds {:.2} bps",
            preview.quote.estimated_price_impact_bps, self.config.max_cex_price_impact_bps
        );
        // A whole quote that also misses the floor cannot help, even without the ceiling.
        // One that clears the floor can come back when the book refills, so it stays open.
        if for_whole {
            match self.candidate_floor_miss(input, walk.prefix, &walk.legs, &preview)? {
                Some(miss) => {
                    walk.answer(venue_id, RefusalKind::BelowFloor);
                    reason = format!("{reason}, and its {miss}");
                }
                None => walk.answer(venue_id, RefusalKind::Transient),
            }
        }
        // The last venue has no venue after it for the rest, so it takes no part.
        if !is_last && let Some(partial) = self.search_safe_cex_allocation(input, venue_id, slice).await? {
            let left = walk.remainder.clone() - partial.request.pay_amount.value.clone();
            let left_amount = ChainTokenAmount::from_raw(input.total_pay.token.clone(), left);
            // A dust remainder is never a leg, so the next exchange takes it all.
            if input.meets_cex_minimum(&left_amount, self.config.cex_min_exec_usd) {
                walk.take_partial(partial);
            }
        }
        let refusal = Refusal {
            reason,
            kind: RefusalKind::Transient,
        };
        walk.refuse(venue_id, refusal, false);
        Ok(Step::Next)
    }

    /// Handles an amount below the venue minimum. With an open partial, the venue is asked for the
    /// remainder and the partial together, and the partial gives way when the venue can take both.
    #[allow(clippy::too_many_arguments)]
    async fn on_below_minimum(
        &self,
        input: &IcpswapFirstPlanInput,
        walk: &mut Walk<'_>,
        venue_id: &str,
        reason: String,
        is_last: bool,
        for_whole: bool,
        ceiling_applies: bool,
    ) -> Result<Step, IcpswapFirstPlannerError> {
        let below = format!("{} amount below minimum ({reason})", venue_id.to_uppercase());
        let Some(partial_value) = walk.open_partial.clone() else {
            let refusal = Refusal {
                reason: below,
                kind: RefusalKind::Minimum,
            };
            walk.refuse(venue_id, refusal, for_whole);
            return Ok(Step::Next);
        };
        let joined = walk.remainder.clone() + partial_value.clone();
        // With one partial, the joined amount is the whole amount, and the answer counts for it.
        let joined_is_whole = joined == walk.whole;
        let (joined_slice, preview) = match self
            .whole_amount_quote(input, venue_id, is_last, &joined, ceiling_applies)
            .await?
        {
            Ok(quoted) => quoted,
            // The reason is kept: without it the row reports only the minimum.
            Err(joined_refusal) => {
                let refusal = Refusal {
                    reason: format!(
                        "{below}; its quote for the whole amount failed: {}",
                        joined_refusal.reason
                    ),
                    kind: joined_refusal.kind,
                };
                walk.refuse(venue_id, refusal, joined_is_whole);
                return Ok(Step::Next);
            }
        };
        let complete = joined_slice == joined;
        // The candidate replaces the open partial, so the floor check leaves the partial out.
        if complete
            && let Some(miss) =
                self.candidate_floor_miss(input, walk.prefix, walk.legs_before_open_partial(), &preview)?
        {
            let refusal = Refusal {
                reason: format!("{below}; its quote for the whole amount: {miss}"),
                kind: RefusalKind::BelowFloor,
            };
            walk.refuse(venue_id, refusal, joined_is_whole);
            return Ok(Step::Next);
        }
        // The partial gives way: this venue takes its amount too.
        let given_back = walk.legs.pop();
        debug_assert!(
            given_back
                .as_ref()
                .is_some_and(|leg| leg.request.pay_amount.value == partial_value),
            "the open partial is the last leg"
        );
        info!(
            "[multi-venue] liq_id={} {venue_id} takes the whole amount and the {} partial is dropped: the remainder was below the {venue_id} minimum ({reason})",
            input.liquidation_id,
            given_back.map_or_else(|| "-".to_string(), |leg| leg.venue_id),
        );
        walk.legs.push(preview);
        walk.open_partial = None;
        if complete {
            return Ok(Step::Done(std::mem::take(&mut walk.legs)));
        }
        // An order cap kept the venue below the joined amount, so the rest goes to the next venue.
        walk.remainder = joined - joined_slice;
        Ok(Step::Next)
    }

    /// Asks one venue for an exact amount, and sorts its answer by the impact ceiling.
    async fn cex_quote(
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
    fn over_ceiling_text(&self, preview: &VenueRoutePreview) -> String {
        format!(
            "quote impact {:.2} bps exceeds {:.2} bps",
            preview.quote.estimated_price_impact_bps, self.config.max_cex_price_impact_bps
        )
    }

    /// The venue's quote for `whole`, when an earlier partial gives way to it,
    /// or why the venue cannot take it. Only a minimum cannot change on a later try.
    async fn whole_amount_quote(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        is_last: bool,
        whole: &Nat,
        ceiling_applies: bool,
    ) -> Result<Result<(Nat, VenueRoutePreview), Refusal>, IcpswapFirstPlannerError> {
        let whole_slice = match self.venue_slice(input, venue_id, is_last, whole) {
            Ok(whole_slice) => whole_slice,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let (reason, kind) = match self
            .cex_quote(input, venue_id, whole_slice.clone(), ceiling_applies)
            .await?
        {
            CexQuote::Safe(preview) => return Ok(Ok((whole_slice, preview))),
            CexQuote::OverCeiling(preview) => (self.over_ceiling_text(&preview), RefusalKind::Transient),
            CexQuote::BelowMinimum(reason) => (format!("below minimum ({reason})"), RefusalKind::Minimum),
            CexQuote::Failed(why) => (why, RefusalKind::Transient),
        };
        Ok(Err(Refusal { reason, kind }))
    }

    /// Quotes one venue alone for the whole amount, after the walk found no candidate.
    /// Returns the preview when its plan clears the floor, or the venue's refusal of the whole amount.
    async fn quote_alone(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        walk: &Walk<'_>,
        ceiling_applies: bool,
    ) -> Result<Result<VenueRoutePreview, Refusal>, IcpswapFirstPlannerError> {
        let venue = venue_id.to_uppercase();
        // A slice below the whole amount is the order cap. The cap still gives way to a dust leftover.
        match self.venue_slice(input, venue_id, false, &walk.whole) {
            Err(refusal) => return Ok(Err(refusal)),
            Ok(slice) if slice != walk.whole => return Ok(Err(self.order_cap_refusal(venue_id))),
            Ok(_) => {}
        }
        let (reason, kind) = match self
            .cex_quote(input, venue_id, walk.whole.clone(), ceiling_applies)
            .await?
        {
            CexQuote::Safe(preview) => match self.candidate_floor_miss(input, walk.prefix, &[], &preview)? {
                None => return Ok(Ok(preview)),
                Some(miss) => (format!("alone for the whole amount: {miss}"), RefusalKind::BelowFloor),
            },
            // A quote over the ceiling that also misses the floor cannot help, so it counts as a floor miss.
            CexQuote::OverCeiling(preview) => match self.candidate_floor_miss(input, walk.prefix, &[], &preview)? {
                Some(miss) => (format!("alone for the whole amount: {miss}"), RefusalKind::BelowFloor),
                None => (
                    format!("alone for the whole amount: {}", self.over_ceiling_text(&preview)),
                    RefusalKind::Transient,
                ),
            },
            CexQuote::BelowMinimum(reason) => (format!("amount below minimum ({reason})"), RefusalKind::Minimum),
            CexQuote::Failed(why) => (why, RefusalKind::Transient),
        };
        Ok(Err(Refusal {
            reason: format!("{venue} {reason}"),
            kind,
        }))
    }

    /// Returns why the plan of the prefix, the legs and the candidate is below the floor, or None when it clears it.
    fn candidate_floor_miss(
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

    /// Returns the refusal of an amount above the Rift order cap.
    fn order_cap_refusal(&self, venue_id: &str) -> Refusal {
        Refusal {
            reason: format!(
                "{} amount exceeds its order cap of ${:.0}",
                venue_id.to_uppercase(),
                self.config.rift_max_order_usd
            ),
            kind: RefusalKind::OrderCap,
        }
    }

    /// False only when the venue is registered and can never carry this pair, whatever the amount.
    pub(super) fn carries(&self, input: &IcpswapFirstPlanInput, venue_id: &str, pay_value: &Nat) -> bool {
        self.venues
            .adapter(venue_id)
            .is_none_or(|adapter| adapter.carries(&input.request_for(venue_id, pay_value.clone())))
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
            _ => Err(Refusal {
                reason: "RIFT order cap cannot be sized without a reference price".to_string(),
                kind: RefusalKind::Transient,
            }),
        }
    }

    /// The amount one venue is asked for: all of `remainder`, or its order cap.
    /// The last venue cannot pass an excess on, so it refuses instead.
    fn venue_slice(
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

    /// One exchange's answer for an exact amount, after its amount check and
    /// the quote guard.
    async fn preview_cex(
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

    /// An exact exchange quote that meets the CEX minimum and the impact
    /// ceiling, or the reason it does not.
    pub(super) async fn preview_safe_cex(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
    ) -> Result<VenueRoutePreview, IcpswapFirstPlannerError> {
        let pay_amount = ChainTokenAmount::from_raw(input.total_pay.token.clone(), pay_value.clone());
        if !input.meets_cex_minimum(&pay_amount, self.config.cex_min_exec_usd) {
            return Err(IcpswapFirstPlannerError::BelowVenueMinimum(format!(
                "{venue_id} amount is below its minimum (${:.2} execution minimum)",
                self.config.cex_min_exec_usd
            )));
        }
        let preview = match self.preview_cex(input, venue_id, pay_value).await? {
            VenuePreviewOutcome::Quoted(preview) => preview,
            VenuePreviewOutcome::BelowMinimum(reason) => {
                return Err(IcpswapFirstPlannerError::BelowVenueMinimum(reason));
            }
            VenuePreviewOutcome::Unavailable(error) | VenuePreviewOutcome::Invalid(error) => {
                return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                    "{venue_id} preview failed: {error}"
                )));
            }
        };
        if !self.is_safe_cex(&preview) {
            return Err(IcpswapFirstPlannerError::NoViableRoute(format!(
                "{venue_id} quote impact {:.2} bps exceeds {:.2} bps",
                preview.quote.estimated_price_impact_bps, self.config.max_cex_price_impact_bps
            )));
        }
        Ok(preview)
    }

    /// Binary-searches the largest allocation one exchange quotes within the
    /// ceiling. A quote failure counts as unsafe, like the ICPSwap search.
    async fn search_safe_cex_allocation(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        pay_value: Nat,
    ) -> Result<Option<VenueRoutePreview>, IcpswapFirstPlannerError> {
        let mut lower = Nat::from(0u8);
        let mut upper = pay_value.clone();
        let proportional_tolerance = pay_value / Nat::from(BPS_DENOMINATOR);
        let tolerance = max(Nat::from(1u8), max(input.total_pay.token.fee(), proportional_tolerance));
        let mut last_safe = None;

        for _ in 0..self.config.max_search_iterations {
            let range = upper.clone() - lower.clone();
            if range <= tolerance {
                break;
            }
            let midpoint = (lower.clone() + upper.clone()) / Nat::from(2u8);
            if midpoint == lower || midpoint == upper {
                break;
            }
            let request = input.request_for(venue_id, midpoint.clone());
            match self.preview_exact(input, venue_id, &request).await {
                Ok(preview) if self.is_safe_cex(&preview) => {
                    lower = midpoint;
                    last_safe = Some(preview);
                }
                Ok(_) | Err(_) => upper = midpoint,
            }
        }

        Ok(last_safe
            .filter(|preview| input.meets_cex_minimum(&preview.request.pay_amount, self.config.cex_min_exec_usd)))
    }

    /// The ceiling is inclusive: a quote exactly at it is safe.
    fn is_safe_cex(&self, preview: &VenueRoutePreview) -> bool {
        preview.quote.estimated_price_impact_bps <= self.config.max_cex_price_impact_bps
    }

    /// The CEX legs of a forced test split, or the waterfall when the split
    /// cannot be shaped. A test setting must never fail a plan.
    pub(super) async fn forced_or_ordered_overflow_previews(
        &self,
        input: &IcpswapFirstPlanInput,
        cex_value: Nat,
        prefix: &[VenueRoutePreview],
    ) -> Result<Result<Vec<VenueRoutePreview>, OverflowMiss>, IcpswapFirstPlannerError> {
        let Some(mexc_target_usd) = self.config.mexc_test_allocation_usd else {
            return self.ordered_overflow_previews(input, cex_value, prefix).await;
        };
        // Without Kraken the MEXC test leg splits against ICPSwap, which cannot take this amount.
        if !self.venues.contains(KRAKEN_VENUE_ID) {
            warn!(
                "[multi-venue] liq_id={} forced CEX split skipped: Kraken is not enabled",
                input.liquidation_id
            );
            return self.ordered_overflow_previews(input, cex_value, prefix).await;
        }
        let Some(reference_price) = input.pay_reference_price_usd else {
            warn!(
                "[multi-venue] liq_id={} forced CEX split skipped: no collateral reference price",
                input.liquidation_id
            );
            return self.ordered_overflow_previews(input, cex_value, prefix).await;
        };
        let mexc_value =
            ChainTokenAmount::from_formatted(input.total_pay.token.clone(), mexc_target_usd / reference_price).value;
        if mexc_value == 0u8 || mexc_value >= cex_value {
            warn!(
                "[multi-venue] liq_id={} forced CEX split skipped: ${mexc_target_usd:.2} to MEXC leaves no Kraken remainder",
                input.liquidation_id
            );
            return self.ordered_overflow_previews(input, cex_value, prefix).await;
        }
        warn!(
            "[multi-venue] liq_id={} TEST-ONLY forced CEX split: ${mexc_target_usd:.2} to MEXC, remainder to Kraken",
            input.liquidation_id
        );
        let kraken_value = cex_value.clone() - mexc_value.clone();
        let abandoned = match self.preview_safe_cex(input, MEXC_VENUE_ID, mexc_value).await {
            Ok(mexc) => match self.preview_safe_cex(input, KRAKEN_VENUE_ID, kraken_value).await {
                Ok(kraken) => match self.candidate_floor_miss(input, prefix, std::slice::from_ref(&mexc), &kraken)? {
                    None => return Ok(Ok(vec![mexc, kraken])),
                    Some(miss) => format!("the forced pair {miss}"),
                },
                Err(error) => format!("{KRAKEN_VENUE_ID} could not quote its remainder ({error})"),
            },
            Err(error) => format!("{MEXC_VENUE_ID} could not quote its forced ${mexc_target_usd:.2} leg ({error})"),
        };
        // Loudly, because the run no longer tests the split it was configured for.
        warn!(
            "[multi-venue] liq_id={} forced CEX split abandoned: {abandoned}; falling back to the ordered CEX waterfall",
            input.liquidation_id
        );
        self.ordered_overflow_previews(input, cex_value, prefix).await
    }
}
