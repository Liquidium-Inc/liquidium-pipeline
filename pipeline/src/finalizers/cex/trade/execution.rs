//! Runs one trade leg as a loop of slices: preview, order, fill progress,
//! and the pause when nothing fills.
use super::*;
use crate::finalizers::cex::utils::parse_market_symbols;
use crate::liquidation::collateral_service::USD_QUOTE_CURRENCY;
use crate::swappers::model::BPS_PER_RATIO_UNIT;
use num_traits::ToPrimitive;

/// The oracle's prices are RAY-scaled, per whole token.
const RAY_PRICE_SCALE: f64 = 1e27;

/// How long a leg waits for its book to come back within the oracle bound
/// before an operator has to decide.
const ORACLE_HOLD_TIMEOUT_SECS: i64 = 30 * 60;

/// Hard stop to avoid unbounded per-leg slicing loops on pathological books.
const MAX_SLICE_EXECUTION_ROUNDS: usize = 128;

/// Orders in a row that fill nothing at the slippage cap before the limit
/// widens. The leg pauses until the next cycle once the widest limit also fills nothing.
const MAX_EMPTY_FILLS_IN_A_ROW: usize = 3;

/// How much each order past the empty fills at the cap widens the IOC limit.
const IOC_WIDEN_STEP_BPS: f64 = 100.0;

/// A fill report rounds its output down by a hundredth of a basis point, so
/// the order keeps a little more room than the exact limit.
const PRICE_ROOM_MARGIN_BPS: f64 = 0.1;

impl<C> CexVenueFinalizer<C>
where
    C: CexBackend,
{
    /// Serialize executions per market to reduce self-induced impact from concurrent liquidations.
    pub(super) async fn acquire_market_lock(&self, market: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut guard = self.market_locks.lock().await;
            guard
                .entry(market.to_string())
                .or_insert_with(|| Arc::new(TokioMutex::new(())))
                .clone()
        };

        lock.lock_owned().await
    }

    /// Execute one route leg by slicing `amount_in` into impact-bounded chunks.
    ///
    /// Detailed algorithm:
    /// - `preview_trade_slice` proposes the next chunk from live orderbook depth:
    ///   soft target (`target_bps`) first, hard-cap fallback second.
    /// - `maybe_mark_trade_dust` stops execution when, after the leg's first fill,
    ///   the chunk and remainder notional are both below `cex_min_exec_usd`.
    /// - after a fill, a last remainder the exchange refuses as below its
    ///   order minimum also ends the leg as dust.
    /// - each accepted chunk is sent as an IOC limit order at the price room the
    ///   slippage cap leaves after the taker fee; after empty fills the limit
    ///   widens in steps to `max_widened_slippage_bps`.
    /// - realized `exec_price` is derived from actual fills and compared to preview
    ///   midpoint to compute realized slippage in bps.
    /// - with a price oracle, no order may fill worse than the oracle price less
    ///   what is left of the route's discount after the earlier legs. The book
    ///   alone sets the preview, so a book that moved after planning would
    ///   otherwise pass. A book past that bound holds the leg, and a long hold
    ///   reaches an operator.
    /// - if realized slippage exceeds the slice's limit, the leg fails fast.
    /// - each executed slice is recorded, and the route slippage is computed from the records.
    ///
    /// Returns `Some((remaining_in, total_out))` once the leg is done, where
    /// `remaining_in` is the unexecuted residual (typically `0` or dust). `None`
    /// means the leg paused with its progress saved; the next cycle resumes it.
    pub(super) async fn execute_trade_leg_slices(
        &self,
        state: &mut CexState,
        leg: &TradeLeg,
        leg_idx: usize,
        total_legs: usize,
        amount_in: f64,
        target_bps: f64,
    ) -> Result<Option<(f64, f64)>, CexBackendError> {
        // Resume from persisted per-leg progress if available.
        let mut remaining_in = state.trade.trade_progress_remaining_in.unwrap_or(amount_in);
        let mut total_out = state.trade.trade_progress_total_out.unwrap_or(0.0);
        // Hard guard against pathological loops when liquidity math cannot converge.
        let mut slice_round_count = 0usize;
        let mut empty_fills_in_a_row = 0usize;

        // One-shot override for the NEXT buy slice only.
        // Normal mode is quote-driven (`Auto`), but if quote truncation is large
        // we can force `BaseQuantity` on the next slice to consume more residual.
        let mut forced_next_buy_mode: Option<BuyOrderInputMode> = None;

        self.sanitize_pending_trade_state_for_leg(state, leg);
        self.adopt_legacy_oracle_record(state, leg, leg_idx, total_out)
            .await
            .inspect_err(|err| state.last_error = Some(err.to_string()))?;

        // Keep slicing until the leg input is consumed (or considered dust).
        while remaining_in > LIQUIDITY_EPS {
            slice_round_count += 1;
            // Prevent unbounded retries if chunk sizing keeps returning tiny progress.
            if slice_round_count > MAX_SLICE_EXECUTION_ROUNDS {
                let err = format!("trade slicing exceeded max rounds for market {}", leg.market);
                state.last_error = Some(err.clone());
                return Err(err.into());
            }

            // Preview the next executable chunk using live orderbook depth.
            // This gives us expected chunk size, midpoint proxy, and expected impact.
            let preview = match self.preview_trade_slice(leg, remaining_in, target_bps).await {
                Ok(preview) => preview,
                Err(err) => {
                    state.last_error = Some(err.clone());
                    return Err(err.into());
                }
            };

            if self
                .maybe_mark_trade_dust(state, leg, total_out, preview.chunk_in, remaining_in)
                .await?
            {
                state.trade.trade_unexecutable_residual_in = Some(remaining_in);
                Self::persist_trade_progress(state, remaining_in, total_out);
                break;
            }

            let limit_bps = self.slice_limit_bps(empty_fills_in_a_row);
            let price_room_bps = Self::price_room_or_err(&leg.side, limit_bps, preview.taker_fee_bps, &leg.market)
                .inspect_err(|err| state.last_error = Some(err.clone()))?;
            let mut price_limit = PriceLimit {
                reference_price: preview.preview_mid_price,
                max_slippage_bps: price_room_bps,
            };

            // The oracle price, the worst net price it allows this leg, and the
            // order price that keeps a fill there after the taker fee.
            let oracle = self
                .oracle_price_bound(leg, state.trade.trade_oracle_route_keep.unwrap_or(1.0))
                .await
                .inspect_err(|err| state.last_error = Some(err.to_string()))?;
            // Every order goes out at today's bound. A resumed order goes out
            // again under its id, and the fill read back may be the one an
            // earlier attempt sent under the bound saved with it, so the fill is
            // judged by the looser of the two.
            let resuming = state
                .trade
                .trade_pending_client_order_id
                .as_ref()
                .is_some_and(|id| !state.trade.trade_applied_client_order_ids.contains(id));
            let oracle_bound = oracle.map(|(_, bound)| bound);
            let fill_bound = match (resuming, state.trade.trade_pending_oracle_bound, oracle_bound) {
                (true, Some(sent_with), Some(today)) if Self::is_worse_price(&leg.side, sent_with, today) => {
                    Some(sent_with)
                }
                _ => oracle_bound,
            };
            let mut oracle_limited = false;
            if let Some(bound) = oracle_bound {
                let order_price = Self::oracle_order_price(&leg.side, bound, preview.taker_fee_bps);
                if !resuming && Self::is_worse_price(&leg.side, preview.best_price, order_price) {
                    let reason = format!(
                        "the best book price {} is past the oracle bound {bound}",
                        preview.best_price
                    );
                    return Self::hold_for_oracle(state, leg, remaining_in, total_out, reason);
                }
                if Self::is_worse_price(&leg.side, Self::limit_price(&leg.side, &price_limit), order_price) {
                    price_limit = PriceLimit {
                        reference_price: order_price,
                        max_slippage_bps: 0.0,
                    };
                    oracle_limited = true;
                }
            }

            let buy_mode = Self::resolve_slice_buy_mode(state, leg, &mut forced_next_buy_mode);
            let pending = self.prepare_pending_slice_request(state, leg, leg_idx, preview.chunk_in, buy_mode);
            state.trade.trade_pending_oracle_bound = fill_bound;

            // The exchange enforces the limit with an IOC order. If it refuses
            // the IOC order, the slice fails and nothing trades without the limit.
            let sent = self
                .backend
                .execute_swap_detailed_with_options(
                    &leg.market,
                    &leg.side,
                    pending.requested_in,
                    SwapExecutionOptions {
                        client_order_id: Some(pending.client_order_id.clone()),
                        buy_mode,
                        max_quote_overspend_bps: Some(self.cex_buy_inverse_overspend_bps as f64),
                        price_limit: Some(price_limit),
                    },
                )
                .await;
            let fill_report = match sent {
                // No order can trade less than the exchange minimum, so the last
                // remainder of a filled leg is dust. The refused order never went out.
                Err(CexBackendError::BelowMinimum(refusal))
                    if total_out > 0.0 && preview.chunk_in >= remaining_in - LIQUIDITY_EPS =>
                {
                    Self::clear_pending_trade_order(state);
                    self.mark_exchange_minimum_dust(state, leg, remaining_in, &refusal)
                        .await;
                    break;
                }
                sent => sent?,
            };

            Self::clear_pending_trade_order(state);
            if fill_report.input_consumed <= LIQUIDITY_EPS {
                // The book moved past the limit and nothing filled. The id is
                // spent, and the next round previews the book again.
                state
                    .trade
                    .trade_applied_client_order_ids
                    .push(pending.client_order_id.clone());
                empty_fills_in_a_row += 1;
                // Widening cannot pass the oracle price, so an order at it is already the widest.
                if empty_fills_in_a_row >= MAX_EMPTY_FILLS_IN_A_ROW
                    && (oracle_limited || limit_bps >= self.max_widened_slippage_bps)
                {
                    if let (true, Some(bound)) = (oracle_limited, oracle_bound) {
                        // Orders at the oracle bound keep missing. This is the
                        // same hold, so it also reaches an operator in time.
                        let reason = format!("orders at the oracle bound {bound} fill nothing");
                        return Self::hold_for_oracle(state, leg, remaining_in, total_out, reason);
                    }
                    // The book keeps moving away. Waiting costs no retry budget,
                    // so the capital is never parked for this alone.
                    Self::persist_trade_progress(state, remaining_in, total_out);
                    warn!(
                        "[cex] liq_id={} {} {}: {} orders in a row filled nothing up to a {:.0} bps limit; retrying next cycle",
                        state.liq_id, leg.market, leg.side, empty_fills_in_a_row, limit_bps
                    );
                    return Ok(None);
                }
                continue;
            }
            empty_fills_in_a_row = 0;
            state.trade.trade_oracle_hold_since_ts = None;
            // What this fill was worth at the oracle price, in the leg's output.
            if let Some((oracle_price, _)) = oracle {
                let at_oracle = if leg.side.eq_ignore_ascii_case("sell") {
                    fill_report.input_consumed * oracle_price
                } else {
                    fill_report.input_consumed / oracle_price
                };
                *state.trade.trade_progress_oracle_out.get_or_insert(0.0) += at_oracle;
            }
            let actual_input_consumed = fill_report.input_consumed;
            let actual_output_received = fill_report.output_received;

            // Advance by actual consumed input (not requested input), so truncation
            // is reflected in state and residual handling remains deterministic.
            Self::apply_slice_fill_progress(
                state,
                &mut remaining_in,
                &mut total_out,
                actual_input_consumed,
                actual_output_received,
            );
            // Spend the id in the same state write as the fill, so no later
            // error can let a retry submit it again.
            state
                .trade
                .trade_applied_client_order_ids
                .push(pending.client_order_id.clone());

            // Convert raw fill amounts into a realized execution price.
            // We need `exec_price` so slippage can be measured against preview mid-price.
            let exec_price =
                match Self::exec_price_from_fill(&leg.market, &leg.side, actual_input_consumed, actual_output_received)
                {
                    Ok(price) => price,
                    Err(err) => {
                        state.last_error = Some(err.clone());
                        return Err(err.into());
                    }
                };

            // Slippage is the realized price drift from preview midpoint, in bps.
            // This is the primary safety metric for adverse execution quality.
            let slice_slippage_bps = Self::slice_slippage_bps(&leg.side, preview.preview_mid_price, exec_price);

            // Record the executed slice before the cap check. A breaching slice
            // still happened, and its record is the durable trace of the breach.
            Self::record_trade_slice(
                state,
                leg_idx,
                leg,
                actual_input_consumed,
                actual_output_received,
                preview.preview_mid_price,
                exec_price,
                slice_slippage_bps,
                preview.preview_impact_bps,
            );

            // A fill past the oracle bound (an order read back from before the
            // bound, or an exchange that ignored the limit) parks the leg, so
            // the next cycle cannot carry the fill on to the next leg. It comes
            // before the slippage check, whose plain error would allow that.
            if let Some(bound) = fill_bound
                && Self::is_worse_price(&leg.side, exec_price, bound)
            {
                let err = format!(
                    "slice on {} {} filled at {} past the oracle bound {} (client_id={}); an operator must decide",
                    leg.market, leg.side, exec_price, bound, pending.client_order_id
                );
                state.last_error = Some(err.clone());
                return Err(CexBackendError::OperatorRequired(err));
            }

            // Enforce hard per-slice slippage limit before allowing leg continuation.
            if slice_slippage_bps > limit_bps {
                let err = format!(
                    "slice slippage too high for {} {}: {:.2} bps > {:.2} bps (client_id={} buy_mode={} requested_in={} actual_in={} actual_out={} preview_mid={} exec_price={})",
                    leg.market,
                    leg.side,
                    slice_slippage_bps,
                    limit_bps,
                    pending.client_order_id,
                    pending.buy_mode_label,
                    pending.requested_in,
                    actual_input_consumed,
                    actual_output_received,
                    preview.preview_mid_price,
                    exec_price
                );
                state.last_error = Some(err.clone());
                return Err(err.into());
            }

            // Emit slice execution log with route and quality context.
            info!(
                "[cex] liq_id={} trade leg {}/{} slice={} market={} side={} in={} out={} slippage_bps={:.2} preview_impact_bps={:.2}",
                state.liq_id,
                leg_idx + 1,
                total_legs,
                slice_round_count,
                leg.market,
                leg.side,
                actual_input_consumed,
                actual_output_received,
                slice_slippage_bps,
                preview.preview_impact_bps
            );

            self.maybe_arm_adaptive_buy_fallback(
                state,
                leg,
                pending.requested_in,
                actual_input_consumed,
                remaining_in,
                &mut forced_next_buy_mode,
            )
            .await;
        }

        Self::persist_trade_progress(state, remaining_in, total_out);
        // Return any unexecuted residual (often 0 or dust) plus total output of this leg.
        Ok(Some((remaining_in, total_out)))
    }

    /// The market's oracle price, quote per base, and the worst net price a
    /// slice on `leg` may fill at. `earlier_keep` is the share of oracle value
    /// the finished legs kept, so the whole route stays within
    /// `max_oracle_discount_bps`. `None` without an oracle.
    ///
    /// An oracle that cannot answer sent nothing to the venue, so the leg
    /// waits as it does for an unreachable venue, then reaches an operator.
    pub(in crate::finalizers::cex) async fn oracle_price_bound(
        &self,
        leg: &TradeLeg,
        earlier_keep: f64,
    ) -> Result<Option<(f64, f64)>, CexBackendError> {
        let Some(oracle) = self.price_oracle.as_deref() else {
            return Ok(None);
        };
        let (base, quote) = parse_market_symbols(&leg.market)
            .ok_or_else(|| format!("cannot read the assets of market {}", leg.market))?;
        let (base, quote) = (oracle_symbol(&base), oracle_symbol(&quote));
        // Quote per base, the way the book prices the market.
        let oracle_price = if base == quote {
            1.0
        } else {
            let unavailable = |err: String| {
                CexBackendError::Unreachable(format!("the price oracle cannot bound {}: {err}", leg.market))
            };
            let prices = tokio::try_join!(oracle_price(oracle, base), oracle_price(oracle, quote));
            let (base_price, quote_price) = prices.map_err(unavailable)?;
            base_price / quote_price
        };
        // Earlier legs that already used the discount leave this one the oracle price.
        let leg_keep = (self.oracle_route_keep() / earlier_keep).min(1.0);
        let bound = if leg.side.eq_ignore_ascii_case("sell") {
            oracle_price * leg_keep
        } else {
            oracle_price / leg_keep
        };
        Ok(Some((oracle_price, bound)))
    }

    /// The least share of oracle value the whole route may keep.
    fn oracle_route_keep(&self) -> f64 {
        1.0 - self.max_oracle_discount_bps / BPS_PER_RATIO_UNIT
    }

    /// A row saved before the oracle bound has no oracle record. Its finished
    /// legs count as having spent the route's whole discount, and its fills on
    /// this leg are valued from their recorded input at today's oracle price,
    /// so no later leg gets the room twice.
    pub(in crate::finalizers::cex) async fn adopt_legacy_oracle_record(
        &self,
        state: &mut CexState,
        leg: &TradeLeg,
        leg_idx: usize,
        total_out: f64,
    ) -> Result<(), CexBackendError> {
        if self.price_oracle.is_none() {
            return Ok(());
        }
        if leg_idx > 0 && state.trade.trade_oracle_route_keep.is_none() {
            state.trade.trade_oracle_route_keep = Some(self.oracle_route_keep());
        }
        if total_out > 0.0 && state.trade.trade_progress_oracle_out.is_none() {
            let spent: f64 = state
                .trade
                .trade_slices
                .iter()
                .filter(|slice| slice.leg_index as usize == leg_idx)
                .map(|slice| slice.amount_in)
                .sum();
            let Some((oracle_price, _)) = self.oracle_price_bound(leg, 1.0).await? else {
                return Ok(());
            };
            let at_oracle = if leg.side.eq_ignore_ascii_case("sell") {
                spent * oracle_price
            } else {
                spent / oracle_price
            };
            if at_oracle <= 0.0 {
                return Err(CexBackendError::OperatorRequired(format!(
                    "{} {}: fills from before the oracle bound have no recorded input; an operator must decide",
                    leg.market, leg.side
                )));
            }
            state.trade.trade_progress_oracle_out = Some(at_oracle);
        }
        Ok(())
    }

    /// The order price whose fill, after the taker fee, is no worse than `bound`.
    fn oracle_order_price(side: &str, bound: f64, taker_fee_bps: f64) -> f64 {
        let fee = taker_fee_bps / BPS_PER_RATIO_UNIT;
        let margin = PRICE_ROOM_MARGIN_BPS / BPS_PER_RATIO_UNIT;
        // A sell pays the fee from its quote output, a buy from its base output.
        if side.eq_ignore_ascii_case("sell") {
            bound / (1.0 - fee) * (1.0 + margin)
        } else {
            bound * (1.0 - fee) * (1.0 - margin)
        }
    }

    /// The order price a limit allows, before the exchange rounds it.
    fn limit_price(side: &str, limit: &PriceLimit) -> f64 {
        let room = limit.max_slippage_bps / BPS_PER_RATIO_UNIT;
        if side.eq_ignore_ascii_case("sell") {
            limit.reference_price * (1.0 - room)
        } else {
            limit.reference_price * (1.0 + room)
        }
    }

    /// Whether `price` is worse for this side than `than`: lower for a sell, higher for a buy.
    pub(in crate::finalizers::cex) fn is_worse_price(side: &str, price: f64, than: f64) -> bool {
        if side.eq_ignore_ascii_case("sell") {
            price < than
        } else {
            price > than
        }
    }

    /// Holds the leg while the book cannot fill within the oracle bound. The
    /// leg retries each cycle; once the hold outlasts its timeout the leg
    /// parks with an alert, and a release starts the hold again. Only a fill ends the hold.
    fn hold_for_oracle(
        state: &mut CexState,
        leg: &TradeLeg,
        remaining_in: f64,
        total_out: f64,
        reason: String,
    ) -> Result<Option<(f64, f64)>, CexBackendError> {
        let now = now_ts();
        let held = now.saturating_sub(*state.trade.trade_oracle_hold_since_ts.get_or_insert(now));
        Self::persist_trade_progress(state, remaining_in, total_out);
        let err = format!("{} {}: {reason} (held {held}s)", leg.market, leg.side);
        state.last_error = Some(err.clone());
        if held >= ORACLE_HOLD_TIMEOUT_SECS {
            return Err(CexBackendError::OperatorRequired(format!(
                "{err}; an operator must decide"
            )));
        }
        warn!("[cex] liq_id={} {}; retrying next cycle", state.liq_id, err);
        Ok(None)
    }

    /// The IOC limit for the next order: the cap until the empty fills at the
    /// cap run out, then one step wider per empty fill, never past the widened maximum.
    fn slice_limit_bps(&self, empty_fills_in_a_row: usize) -> f64 {
        let widenings = empty_fills_in_a_row.saturating_sub(MAX_EMPTY_FILLS_IN_A_ROW - 1);
        (self.max_sell_slippage_bps + IOC_WIDEN_STEP_BPS * widenings as f64).min(self.max_widened_slippage_bps)
    }

    fn persist_trade_progress(state: &mut CexState, remaining_in: f64, total_out: f64) {
        state.trade.trade_progress_remaining_in = Some(remaining_in);
        state.trade.trade_progress_total_out = Some(total_out);
    }

    fn apply_slice_fill_progress(
        state: &mut CexState,
        remaining_in: &mut f64,
        total_out: &mut f64,
        actual_input_consumed: f64,
        actual_output_received: f64,
    ) {
        *remaining_in = (*remaining_in - actual_input_consumed).max(0.0);
        *total_out += actual_output_received;
        Self::persist_trade_progress(state, *remaining_in, *total_out);
    }

    /// Convert fill amounts into execution price according to side semantics.
    pub(super) fn exec_price_from_fill(
        market: &str,
        side: &str,
        chunk_in: f64,
        filled_out: f64,
    ) -> Result<f64, String> {
        let exec_price = if side.eq_ignore_ascii_case("sell") {
            if chunk_in > 0.0 { filled_out / chunk_in } else { 0.0 }
        } else if filled_out > 0.0 {
            chunk_in / filled_out
        } else {
            0.0
        };

        if exec_price <= 0.0 || !exec_price.is_finite() {
            return Err(format!("invalid execution price for {} {}", market, side));
        }
        Ok(exec_price)
    }

    /// How far an order's price may move from the preview price, so that a fill
    /// at that price, net of the taker fee, stays within `limit_bps`.
    pub(in crate::finalizers::cex) fn price_room_bps(side: &str, limit_bps: f64, taker_fee_bps: f64) -> f64 {
        let limit = limit_bps / BPS_PER_RATIO_UNIT;
        let fee = taker_fee_bps / BPS_PER_RATIO_UNIT;
        // A sell pays the fee from its quote output, a buy from its base output.
        let room = if side.eq_ignore_ascii_case("sell") {
            1.0 - (1.0 - limit) / (1.0 - fee)
        } else {
            (1.0 + limit) * (1.0 - fee) - 1.0
        };
        room * BPS_PER_RATIO_UNIT - PRICE_ROOM_MARGIN_BPS
    }

    /// The room an order gets, or the reason the fee leaves none. A route
    /// without room would take the deposit and never trade.
    pub(in crate::finalizers::cex) fn price_room_or_err(
        side: &str,
        limit_bps: f64,
        taker_fee_bps: f64,
        market: &str,
    ) -> Result<f64, String> {
        let room = Self::price_room_bps(side, limit_bps, taker_fee_bps);
        if room <= 0.0 {
            return Err(format!(
                "the {limit_bps:.0} bps limit on {market} leaves no room for its {taker_fee_bps:.0} bps taker fee"
            ));
        }
        Ok(room)
    }

    /// Compute slippage in bps from preview mid and realized execution price.
    pub(super) fn slice_slippage_bps(side: &str, preview_mid_price: f64, exec_price: f64) -> f64 {
        if side.eq_ignore_ascii_case("sell") {
            ((preview_mid_price - exec_price) / preview_mid_price * BPS_PER_RATIO_UNIT).max(0.0)
        } else {
            ((exec_price - preview_mid_price) / preview_mid_price * BPS_PER_RATIO_UNIT).max(0.0)
        }
    }
}

/// The oracle names chain-key assets after the underlying: `CKBTC` is `BTC`.
fn oracle_symbol(symbol: &str) -> &str {
    match symbol.strip_prefix("CK") {
        Some(underlying) if !underlying.is_empty() => underlying,
        _ => symbol,
    }
}

/// The quote currency of the exchange markets priced in dollars, for example Kraken's `ICP_USD`.
const FIAT_USD: &str = "USD";

/// Returns the oracle price of `symbol` in USDT. USDT and USD both price at 1, because the oracle has no live USD price.
async fn oracle_price(oracle: &dyn PriceOracle, symbol: &str) -> Result<f64, String> {
    if symbol == USD_QUOTE_CURRENCY || symbol == FIAT_USD {
        return Ok(1.0);
    }
    let (price_ray, _) = oracle.get_price(symbol, USD_QUOTE_CURRENCY).await?;
    let price = price_ray.0.to_f64().unwrap_or(f64::NAN) / RAY_PRICE_SCALE;
    if !price.is_finite() || price <= 0.0 {
        return Err(format!("the oracle has no usable {symbol} price"));
    }
    Ok(price)
}
