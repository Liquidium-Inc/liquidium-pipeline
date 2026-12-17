//! Withdraws collateral that a liquidation paid as supply shares. Then it gives the row to the swap.
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use candid::{Nat, Principal};
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use liquidium_pipeline_core::types::protocol_types::ProtocolError;
use tracing::{info, warn};

use crate::finalizers::multi_venue::reference_price_usd;
use crate::liquidation::share_position_adapter::{
    PayoutQuery, SharePositions, WITHDRAW_EXPIRY_SECS, WithdrawAccepted, WithdrawFailure,
};
use crate::persistance::{LiqMetaWrapper, LiqResultRecord, OpenWithdraw, ResultStatus, ShareHolding, WalStore};
use crate::utils::now_ts;
use crate::wal::{decode_receipt_wrapper, encode_meta};
use crate::watchdog::{Watchdog, WatchdogEvent, noop_watchdog};

#[path = "notices.rs"]
mod notices;
#[path = "payout_check.rs"]
mod payout_check;
#[path = "row_updates.rs"]
mod row_updates;
#[path = "share_withdraw_utils.rs"]
mod share_withdraw_utils;
#[path = "withdraw_call.rs"]
mod withdraw_call;
#[path = "withdraw_rules.rs"]
mod withdraw_rules;

/// Limits the rows visited before the next tick resumes in ID order.
const HELD_ROWS_PER_TICK: usize = 500;
/// One tick starts no new row after this time. It is half of the worker's limit for the step.
const TICK_BUDGET: Duration = Duration::from_secs(60);
/// The step sends no withdraw below this many ledger fees. The pool cannot pay an amount that is not more than its fee.
const MIN_WITHDRAW_FEES: u32 = 10;
/// The wait before the next try, for example after the pool had no liquidity.
const RETRY_SECS: i64 = 60;
/// The wait after the canister refused a withdraw for a reason that can pass, for example a frozen pool.
const REFUSED_RETRY_SECS: i64 = 300;
/// A payout that is not on the ledger after this time goes to an operator.
const PAYOUT_PARK_SECS: i64 = 3_600;
/// The bot clock and the canister clock can differ by this much.
const CLOCK_MARGIN_SECS: i64 = 120;
/// The pause between two logs of the held totals.
const TOTALS_LOG_SECS: i64 = 60;

pub struct ShareWithdrawWatcher<D: WalStore> {
    wal: Arc<D>,
    payouts: Option<Arc<crate::liquidation::supply_service::SupplyOperations>>,
    positions: Arc<dyn SharePositions>,
    /// Receives the tokens of a row that swaps.
    trader: Principal,
    /// Receives the tokens of a row without a swap.
    liquidator: Principal,
    watchdog: Arc<dyn Watchdog>,
    announced: Mutex<HashSet<String>>,
    after_id: Mutex<Option<String>>,
    totals_logged_at: Mutex<i64>,
}

/// One held row with its decoded state.
struct HeldRow {
    row: LiqResultRecord,
    wrapper: LiqMetaWrapper,
    holding: ShareHolding,
}

impl<D: WalStore> ShareWithdrawWatcher<D> {
    pub fn new(wal: Arc<D>, positions: Arc<dyn SharePositions>, trader: Principal, liquidator: Principal) -> Self {
        Self {
            wal,
            payouts: None,
            positions,
            trader,
            liquidator,
            watchdog: noop_watchdog(),
            announced: Mutex::new(HashSet::new()),
            after_id: Mutex::new(None),
            totals_logged_at: Mutex::new(0),
        }
    }

    pub(crate) fn with_payouts(mut self, payouts: Arc<crate::liquidation::supply_service::SupplyOperations>) -> Self {
        self.payouts = Some(payouts);
        self
    }

    pub fn with_watchdog(mut self, watchdog: Arc<dyn Watchdog>) -> Self {
        self.watchdog = watchdog;
        self
    }

    /// Resumes after the last attempted row, including when a worker timeout interrupted the tick.
    pub async fn tick(&self) -> Result<(), String> {
        let started = Instant::now();
        let after = self.after_id.lock().expect("share cursor").clone();
        let mut rows = self.held_page(after.clone()).await?;
        if rows.is_empty() && after.is_some() {
            rows = self.held_page(None).await?;
        }
        let full = rows.len() == HELD_ROWS_PER_TICK;
        let last = rows.last().map(|row| row.id.clone());
        if rows.is_empty() {
            *self.after_id.lock().expect("share cursor") = None;
            return Ok(());
        }
        let held = self.decode_held(rows).await;
        self.log_totals(&held);
        let mut busy = self.wal.guarded_share_pools().await.map_err(|e| e.to_string())?;
        for mut entry in held {
            if started.elapsed() > TICK_BUDGET {
                return Ok(());
            }
            *self.after_id.lock().expect("share cursor") = Some(entry.row.id.clone());
            self.announce(&entry).await;
            if let Err(error) = self.step(&mut entry, &mut busy).await {
                warn!(liq_id = %entry.row.id, "[shares] step failed: {error}");
            }
        }
        *self.after_id.lock().expect("share cursor") = if full { last } else { None };
        Ok(())
    }

    async fn held_page(&self, after: Option<String>) -> Result<Vec<LiqResultRecord>, String> {
        self.wal
            .list_by_status_after(ResultStatus::HeldAsShares, after, HELD_ROWS_PER_TICK)
            .await
            .map_err(|error| error.to_string())
    }

    /// Returns the held rows with their decoded state. A row without a readable share state goes to an operator.
    async fn decode_held(&self, rows: Vec<LiqResultRecord>) -> Vec<HeldRow> {
        let mut held = Vec::with_capacity(rows.len());
        for row in rows {
            match decode_receipt_wrapper(&row) {
                Ok(Some(wrapper)) if wrapper.share_holding.is_some() => {
                    let holding = wrapper.share_holding.clone().expect("checked above");
                    held.push(HeldRow { row, wrapper, holding });
                }
                Ok(_) => self.park_unreadable(&row.id, "held row has no share state").await,
                Err(error) => self.park_unreadable(&row.id, &error).await,
            }
        }
        held
    }

    /// Skips a busy pool so the watcher can reach other positions.
    async fn try_lock_pool(pool: Principal) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        tokio::time::timeout(Duration::from_secs(1), crate::liquidation::supply_lock::acquire(pool))
            .await
            .ok()
    }

    /// Advances a payout or starts a withdrawal when no unbounded debit can consume its shares.
    async fn step(&self, entry: &mut HeldRow, busy: &mut HashSet<Principal>) -> Result<(), String> {
        let pool = entry.holding.pool;
        match entry.holding.open.clone() {
            Some(OpenWithdraw::Accepted {
                outflow_id,
                amount,
                after_index,
                at,
            }) => {
                let Some(_guard) = Self::try_lock_pool(pool).await else {
                    return Ok(());
                };
                let current = self
                    .wal
                    .get_result(&entry.row.id)
                    .await
                    .map_err(|error| error.to_string())?;
                if current
                    .is_none_or(|row| row.meta_json != entry.row.meta_json || row.status != ResultStatus::HeldAsShares)
                {
                    return Ok(());
                }
                self.check_payout(entry, outflow_id, amount, after_index, at).await
            }
            Some(OpenWithdraw::Submitting {
                amount,
                expiry_timestamp,
                ..
            }) => self.review_unknown_withdraw(entry, amount, expiry_timestamp).await,
            None if entry.holding.arrived != 0u8 && entry.holding.remaining() <= Self::min_withdraw(entry) => {
                self.release(entry).await
            }
            None if busy.contains(&pool) => Ok(()),
            None => {
                let Some(_guard) = Self::try_lock_pool(pool).await else {
                    return Ok(());
                };
                if self.payouts.is_none()
                    && entry.holding.earmarked_shares.is_none()
                    && self
                        .wal
                        .pending_supply_share_change(pool)
                        .await
                        .map_err(|error| error.to_string())?
                {
                    return Ok(());
                }
                let started = self.start_withdraw(entry).await;
                // Only a row whose withdraw started takes the pool.
                // A row that waits leaves the pool to the next row.
                if entry.holding.needs_pool_guard() {
                    busy.insert(pool);
                }
                started
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
