//! The oracle prices that bound the venue quotes of one plan: a live read first, then the recorded prices.
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use tracing::{debug, warn};

use super::{IcpswapFirstPlanInput, IcpswapFirstPlanner};
use crate::liquidation::collateral_service::USD_QUOTE_CURRENCY;

/// Maps a ledger token onto the symbol the price oracle is keyed by.
///
/// The registry names chain-key wrappers after their ledger (`ckUSDC`) while the
/// oracle prices the underlying asset (`USDC`), so the prefix is stripped here.
pub(in crate::finalizers::multi_venue) fn oracle_price_symbol(token: &ChainToken) -> String {
    let symbol = token.symbol();
    match symbol.strip_prefix("ck") {
        Some(underlying) if !underlying.is_empty() => underlying.to_string(),
        _ => symbol,
    }
}

/// Returns the RAY-scaled price when it is above zero, or `None`.
pub(super) fn positive_price(price_ray: &Nat) -> Option<Nat> {
    (price_ray > &Nat::from(0u8)).then(|| price_ray.clone())
}

impl IcpswapFirstPlanner {
    /// Prefers a live oracle read over the prices recorded on the receipt.
    ///
    /// The recorded prices are captured before the liquidation executes, so by
    /// planning time the market may have moved and a one-sided guard would
    /// reject quotes that are honest at the current price. They are used only as
    /// a fallback, and only while young enough; past that the guard stands down
    /// instead of blocking collateral the liquidation already holds.
    pub(super) async fn resolve_oracle_prices(
        &self,
        input: &IcpswapFirstPlanInput,
        quoted_at: i64,
    ) -> IcpswapFirstPlanInput {
        let mut resolved = input.clone();
        if let Some((pay_price, receive_price)) = self.live_oracle_prices(input).await {
            debug!(
                "[multi-venue] liq_id={} using live oracle prices for the venue quote guard",
                input.liquidation_id
            );
            resolved.pay_reference_price_ray = Some(pay_price);
            resolved.receive_reference_price_ray = Some(receive_price);
            return resolved;
        }
        if resolved.pay_reference_price_ray.is_none() {
            return resolved;
        }

        // An unknown capture time is treated as too old: it cannot be shown to
        // describe the current market.
        let age_secs = input
            .reference_price_captured_at
            .map(|captured_at| quoted_at.saturating_sub(captured_at));
        match age_secs {
            Some(age) if age <= self.config.oracle_snapshot_max_age_secs => {
                debug!(
                    "[multi-venue] liq_id={} oracle unavailable; using recorded prices from {age}s ago",
                    input.liquidation_id
                );
            }
            _ => {
                warn!(
                    "[multi-venue] liq_id={} oracle unavailable and recorded prices are stale (age={:?}s, max={}s); skipping the venue quote oracle guard",
                    input.liquidation_id, age_secs, self.config.oracle_snapshot_max_age_secs
                );
                resolved.pay_reference_price_ray = None;
                resolved.receive_reference_price_ray = None;
            }
        }
        resolved
    }

    /// Reads both sides of the pair from the oracle, or `None` when no oracle is
    /// configured, or when either price is missing or unusable. A partial answer
    /// is never mixed with a recorded price: the two must describe one instant.
    async fn live_oracle_prices(&self, input: &IcpswapFirstPlanInput) -> Option<(Nat, Nat)> {
        let oracle = self.price_oracle.as_ref()?;
        let pay_symbol = oracle_price_symbol(&input.total_pay.token);
        let receive_symbol = oracle_price_symbol(&input.debt_repaid.token);
        let (pay, receive) = tokio::join!(
            oracle.get_price(&pay_symbol, USD_QUOTE_CURRENCY),
            oracle.get_price(&receive_symbol, USD_QUOTE_CURRENCY),
        );
        match (pay, receive) {
            (Ok((pay_price, _)), Ok((receive_price, _))) => {
                match (positive_price(&pay_price), positive_price(&receive_price)) {
                    (Some(pay_price), Some(receive_price)) => Some((pay_price, receive_price)),
                    _ => {
                        warn!(
                            "[multi-venue] liq_id={} oracle returned a non-positive price for {pay_symbol} or {receive_symbol}",
                            input.liquidation_id
                        );
                        None
                    }
                }
            }
            (pay, receive) => {
                warn!(
                    "[multi-venue] liq_id={} live oracle read failed ({pay_symbol}: {:?}, {receive_symbol}: {:?})",
                    input.liquidation_id,
                    pay.err(),
                    receive.err()
                );
                None
            }
        }
    }
}
