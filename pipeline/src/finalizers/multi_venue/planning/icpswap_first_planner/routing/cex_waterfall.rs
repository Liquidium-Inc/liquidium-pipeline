//! The CEX side of a plan is an ordered waterfall: each exchange takes what it
//! can quote within the CEX impact ceiling, and the next one takes the rest.
//! The forced test split, which can replace the waterfall, is in `test_splits.rs`.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use tracing::info;

pub(super) use super::overflow_refusals::{OverflowMiss, OverflowSearch};
use super::overflow_refusals::{
    OverflowSearch::{Legs, Miss},
    VenueAnswer::{self, Refused, Taken},
};
use super::{
    IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError, KRAKEN_VENUE_ID, MEXC_VENUE_ID,
    RIFT_VENUE_ID,
    cex_quotes::CexQuote,
    overflow_refusals::{Refusal, RefusalKind, overflow_miss, refusal_summary},
};
use crate::finalizers::multi_venue::VenueRoutePreview;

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
    ) -> Result<OverflowSearch, IcpswapFirstPlannerError> {
        if self.overflow_venue_ids.is_empty() {
            return Ok(Miss(OverflowMiss::Inconclusive(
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
            return Ok(Miss(OverflowMiss::BelowMinimum(summary)));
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
                return Ok(Legs(legs));
            }
        }
        // Second pass: a venue that answered only for a part is asked alone for the whole amount.
        // The first venue that clears the floor takes it.
        for venue_id in &venue_ids {
            if walk.answered(venue_id) {
                continue;
            }
            match self.quote_alone(input, venue_id, &walk, ceiling_applies).await? {
                Taken(preview) => return Ok(Legs(vec![preview])),
                Refused(refusal) => walk.refuse(venue_id, refusal, true),
            }
        }
        // Only an amount every exchange refused as too small is a dead end; an
        // outage, a thin book or a price can clear by the next cycle (audit L17).
        Ok(Miss(walk.into_miss(&absent)))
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
                let refusal = Refusal::of(venue_id, miss, RefusalKind::BelowFloor);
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
                let refusal = Refusal::of(venue_id, why, RefusalKind::Transient);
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
        let mut reason = self.over_ceiling_text(&preview);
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
        walk.refuse(venue_id, Refusal::of(venue_id, reason, RefusalKind::Transient), false);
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
            Taken(quoted) => quoted,
            // The reason is kept: without it the row reports only the minimum.
            Refused(joined_refusal) => {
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

    /// The venue's quote for `whole`, when an earlier partial gives way to it,
    /// or why the venue cannot take it. Only a minimum cannot change on a later try.
    async fn whole_amount_quote(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        is_last: bool,
        whole: &Nat,
        ceiling_applies: bool,
    ) -> Result<VenueAnswer<(Nat, VenueRoutePreview)>, IcpswapFirstPlannerError> {
        let whole_slice = match self.venue_slice(input, venue_id, is_last, whole) {
            Ok(whole_slice) => whole_slice,
            Err(refusal) => return Ok(Refused(refusal)),
        };
        let (reason, kind) = match self
            .cex_quote(input, venue_id, whole_slice.clone(), ceiling_applies)
            .await?
        {
            CexQuote::Safe(preview) => return Ok(Taken((whole_slice, preview))),
            CexQuote::OverCeiling(preview) => (self.over_ceiling_text(&preview), RefusalKind::Transient),
            CexQuote::BelowMinimum(reason) => (format!("below minimum ({reason})"), RefusalKind::Minimum),
            CexQuote::Failed(why) => (why, RefusalKind::Transient),
        };
        Ok(Refused(Refusal { reason, kind }))
    }

    /// Quotes one venue alone for the whole amount, after the walk found no candidate.
    /// Returns the preview when its plan clears the floor, or the venue's refusal of the whole amount.
    async fn quote_alone(
        &self,
        input: &IcpswapFirstPlanInput,
        venue_id: &str,
        walk: &Walk<'_>,
        ceiling_applies: bool,
    ) -> Result<VenueAnswer<VenueRoutePreview>, IcpswapFirstPlannerError> {
        // A slice below the whole amount is the order cap. The cap still gives way to a dust leftover.
        match self.venue_slice(input, venue_id, false, &walk.whole) {
            Err(refusal) => return Ok(Refused(refusal)),
            Ok(slice) if slice != walk.whole => return Ok(Refused(self.order_cap_refusal(venue_id))),
            Ok(_) => {}
        }
        let (reason, kind) = match self
            .cex_quote(input, venue_id, walk.whole.clone(), ceiling_applies)
            .await?
        {
            CexQuote::Safe(preview) => match self.candidate_floor_miss(input, walk.prefix, &[], &preview)? {
                None => return Ok(Taken(preview)),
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
        Ok(Refused(Refusal::of(venue_id, reason, kind)))
    }
}
