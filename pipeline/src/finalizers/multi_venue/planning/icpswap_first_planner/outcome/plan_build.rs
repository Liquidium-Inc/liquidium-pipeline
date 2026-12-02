//! Plan building: the combined edge of the selected quotes, the profit floor, and the saved execution state.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use tracing::warn;

use super::{ICPSWAP_FIRST_STRATEGY_ID, IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerError};
use crate::{
    finalizers::multi_venue::{
        VenueRoutePreview,
        planning::icpswap_first_planner_utils::{edge_bps, meets_minimum_edge, preview_to_leg, sum_leg_outputs},
    },
    persistance::{
        MultiVenueAllocationReason, MultiVenueExecutionOutcome, MultiVenueExecutionPlan, MultiVenueExecutionState,
        VenueLegState,
    },
};

/// A quote's priced side costs in receive-token units.
fn side_cost_total(preview: &VenueRoutePreview) -> Nat {
    preview
        .priced_side_costs
        .iter()
        .flatten()
        .fold(Nat::from(0u8), |total, priced| {
            total + priced.receive_equivalent.clone()
        })
}

/// An output after side costs, never below zero.
fn after_side_costs(output: &Nat, side_costs: &Nat) -> Nat {
    crate::utils::nat_saturating_sub(output, side_costs)
}

/// The combined output of a candidate plan, after side costs, against the debt that it repays.
struct PlanEdge {
    estimated_receive: ChainTokenAmount,
    conservative_receive: ChainTokenAmount,
    side_cost: Nat,
    net_receive: ChainTokenAmount,
    combined_net_edge_bps: f64,
    required_edge_bps: i32,
    clears_floor: bool,
}

impl IcpswapFirstPlanner {
    /// Builds the plan, and returns `NoViableRoute` for a held row below its floor, so that the row gets a new try.
    /// A caller that knows that every venue gave a price uses `build_state_final`.
    pub(super) fn build_state(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: Vec<VenueRoutePreview>,
        allocation_reason: MultiVenueAllocationReason,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        self.build_state_final(input, previews, allocation_reason, quoted_at)
            .map_err(|error| match error {
                IcpswapFirstPlannerError::NotInProfit(reason) => IcpswapFirstPlannerError::NoViableRoute(reason),
                other => other,
            })
    }

    /// Returns the combined edge of a candidate plan, after side costs, and whether it clears the floor of the row.
    fn plan_edge(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: &[VenueRoutePreview],
    ) -> Result<PlanEdge, IcpswapFirstPlannerError> {
        if let Some(unpriced) = previews
            .iter()
            .find(|preview| preview.priced_side_costs.is_none() && !preview.side_costs.is_empty())
        {
            return Err(IcpswapFirstPlannerError::InvalidInput(format!(
                "{} side costs were not priced",
                unpriced.venue_id
            )));
        }
        let side_cost = previews
            .iter()
            .fold(Nat::from(0u8), |total, preview| total + side_cost_total(preview));
        let legs: Vec<VenueLegState> = previews.iter().cloned().map(preview_to_leg).collect();
        let estimated_receive = sum_leg_outputs(&legs, false)?;
        let conservative_receive = sum_leg_outputs(&legs, true)?;
        // Costs paid from other balances still come out of the liquidation's result.
        let net_receive = ChainTokenAmount::from_raw(
            conservative_receive.token.clone(),
            after_side_costs(&conservative_receive.value, &side_cost),
        );
        let combined_net_edge_bps = edge_bps(&net_receive, &input.debt_repaid)?;

        // Every quote is still held to the oracle by `validate_venue_preview`.
        // A held row uses the same floor as other rows, because its debt is already repaid.
        let required_edge_bps = self.config.required_edge_bps(input.buy_bad_debt);
        let clears_floor = meets_minimum_edge(&net_receive, &input.debt_repaid, required_edge_bps)?;
        Ok(PlanEdge {
            estimated_receive,
            conservative_receive,
            side_cost,
            net_receive,
            combined_net_edge_bps,
            required_edge_bps,
            clears_floor,
        })
    }

    /// Returns why the plan of these previews is below the floor of the row, or None when it clears it.
    pub(super) fn floor_miss(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: &[VenueRoutePreview],
    ) -> Result<Option<String>, IcpswapFirstPlannerError> {
        let edge = self.plan_edge(input, previews)?;
        Ok((!edge.clears_floor).then(|| {
            format!(
                "plan has {:.2} bps edge, below required {} bps",
                edge.combined_net_edge_bps, edge.required_edge_bps
            )
        }))
    }

    // Converts selected previews into persisted legs, enforces the combined
    // conservative edge, and validates the complete execution state.
    // For a held row below its floor, it returns `NotInProfit`, which sends the row to recovery.
    pub(super) fn build_state_final(
        &self,
        input: &IcpswapFirstPlanInput,
        previews: Vec<VenueRoutePreview>,
        allocation_reason: MultiVenueAllocationReason,
        quoted_at: i64,
    ) -> Result<MultiVenueExecutionState, IcpswapFirstPlannerError> {
        let PlanEdge {
            estimated_receive,
            conservative_receive,
            side_cost,
            net_receive,
            combined_net_edge_bps,
            required_edge_bps,
            clears_floor,
        } = self.plan_edge(input, &previews)?;
        let market_outputs: Vec<_> = previews.iter().map(|preview| preview.market_receive.clone()).collect();
        let legs: Vec<VenueLegState> = previews.into_iter().map(preview_to_leg).collect();

        if !clears_floor {
            warn!(
                liq_id = %input.liquidation_id,
                debt_repaid = %input.debt_repaid.formatted(),
                collateral = %input.total_pay.formatted(),
                estimated_receive = %estimated_receive.formatted(),
                conservative_receive = %conservative_receive.formatted(),
                side_cost_receive = %ChainTokenAmount::from_raw(net_receive.token.clone(), side_cost).formatted(),
                net_receive = %net_receive.formatted(),
                edge_bps = combined_net_edge_bps,
                required_edge_bps,
                "[multi-venue] rejected plan recovery breakdown"
            );
            for (leg, market_output) in legs.iter().zip(market_outputs) {
                let quote = &leg.quote;
                let market_receive = market_output.map(|value| {
                    ChainTokenAmount::from_raw(quote.estimated_receive.token.clone(), value).formatted()
                });
                let conservative_deduction = ChainTokenAmount::from_raw(
                    quote.estimated_receive.token.clone(),
                    quote.estimated_receive.value.clone() - quote.conservative_receive.value.clone(),
                );
                warn!(
                    liq_id = %input.liquidation_id,
                    venue = %leg.venue_id,
                    route = %quote.route_id,
                    pay_amount = %quote.pay_amount.formatted(),
                    market_receive_before_fixed_fees = ?market_receive,
                    estimated_receive = %quote.estimated_receive.formatted(),
                    conservative_deduction = %conservative_deduction.formatted(),
                    conservative_receive = %quote.conservative_receive.formatted(),
                    price_impact_bps = quote.estimated_price_impact_bps,
                    "[multi-venue] rejected plan leg breakdown"
                );
                for cost in &quote.side_costs {
                    warn!(
                        liq_id = %input.liquidation_id,
                        venue = %leg.venue_id,
                        label = %cost.cost.label,
                        symbol = %cost.cost.symbol,
                        amount_raw = %cost.cost.amount,
                        decimals = cost.cost.decimals,
                        receive_equivalent = %ChainTokenAmount::from_raw(
                            net_receive.token.clone(), cost.receive_equivalent.clone()
                        ).formatted(),
                        "[multi-venue] rejected plan side cost"
                    );
                }
            }
            let reason = format!(
                "combined conservative output has {:.2} bps edge, below required {} bps",
                combined_net_edge_bps, required_edge_bps
            );
            return Err(if input.held_as_shares {
                IcpswapFirstPlannerError::NotInProfit(reason)
            } else {
                IcpswapFirstPlannerError::NoViableRoute(reason)
            });
        }

        let state = MultiVenueExecutionState {
            plan: MultiVenueExecutionPlan {
                strategy_id: ICPSWAP_FIRST_STRATEGY_ID.to_string(),
                total_pay: input.total_pay.clone(),
                receive_asset: input.receive_asset.clone(),
                debt_repaid: input.debt_repaid.clone(),
                allocation_reason,
                min_net_edge_bps: self.config.min_net_edge_bps,
                enforced_min_net_edge_bps: Some(required_edge_bps),
                estimated_receive,
                side_cost_receive: Some(ChainTokenAmount::from_raw(
                    conservative_receive.token.clone(),
                    side_cost,
                )),
                conservative_receive,
                combined_net_edge_bps,
                quoted_at,
            },
            legs,
            outcome: MultiVenueExecutionOutcome::Running,
        };
        state.validate().map_err(IcpswapFirstPlannerError::InvalidInput)?;
        Ok(state)
    }
}
