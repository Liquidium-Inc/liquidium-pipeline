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

/// The number of held rows that one tick reads. The next ticks take a larger backlog, oldest first.
const HELD_ROWS_PER_TICK: usize = 500;
/// The number of operator rows that one tick reads, to find parked share rows.
const PARKED_ROWS_PER_TICK: usize = 2_000;
/// One tick starts no new row after this time. It is half of the worker's limit for the step.
const TICK_BUDGET: Duration = Duration::from_secs(60);
/// The step sends no withdraw below this many ledger fees. The pool cannot pay an amount that is not more than its fee.
const MIN_WITHDRAW_FEES: u32 = 10;
/// The pool takes at most this many ledger fees out of a payout (two transfers, and one spare).
const MAX_PAYOUT_FEES: u32 = 3;
/// The wait before the next try, for example after the pool had no liquidity.
const RETRY_SECS: i64 = 60;
/// The wait after the canister refused a withdraw for a reason that can pass, for example a frozen pool.
const REFUSED_RETRY_SECS: i64 = 300;
/// A payout that is not on the ledger after this time goes to an operator.
const PAYOUT_PARK_SECS: i64 = 3_600;
/// The bot clock and the canister clock can differ by this much.
const CLOCK_MARGIN_SECS: i64 = 120;
/// The last row takes the whole position only when the position is at most this much above the row amount.
/// A larger surplus is not interest, because it belongs to other rows, for example parked rows.
const MAX_INTEREST_BPS: u32 = 500;
/// The pause between two logs of the held totals.
const TOTALS_LOG_SECS: i64 = 60;

pub struct ShareWithdrawWatcher<D: WalStore> {
    wal: Arc<D>,
    positions: Arc<dyn SharePositions>,
    /// Receives the tokens of a row that swaps.
    trader: Principal,
    /// Receives the tokens of a row without a swap.
    liquidator: Principal,
    watchdog: Arc<dyn Watchdog>,
    announced: Mutex<HashSet<String>>,
    totals_logged_at: Mutex<i64>,
}

/// One held row with its decoded state.
struct HeldRow {
    row: LiqResultRecord,
    wrapper: LiqMetaWrapper,
    holding: ShareHolding,
}

/// The pools of one tick: the rows with shares left in each pool, and the pools with an open withdraw.
struct PoolSlots {
    /// Held rows and parked rows both count, because a parked row still owns its shares.
    rows_by_pool: HashMap<Principal, usize>,
    /// A full page of held or parked rows can hide more rows of a pool. Then no row counts as the last one.
    page_is_full: bool,
    /// Each pool has at most one open withdraw, because a two-step payout has no id to tell two payouts apart.
    busy: HashSet<Principal>,
}

/// The share state of the rows that wait for an operator.
struct ParkedHoldings {
    holdings: Vec<ShareHolding>,
    /// True when the page is full, so more parked rows can exist.
    page_is_full: bool,
}

impl PoolSlots {
    /// True when the pages show every row, and no other held or parked row of `pool` has shares left.
    fn only_row(&self, pool: Principal) -> bool {
        !self.page_is_full && self.rows_by_pool.get(&pool).copied().unwrap_or(0) <= 1
    }
}

impl<D: WalStore> ShareWithdrawWatcher<D> {
    pub fn new(wal: Arc<D>, positions: Arc<dyn SharePositions>, trader: Principal, liquidator: Principal) -> Self {
        Self {
            wal,
            positions,
            trader,
            liquidator,
            watchdog: noop_watchdog(),
            announced: Mutex::new(HashSet::new()),
            totals_logged_at: Mutex::new(0),
        }
    }

    pub fn with_watchdog(mut self, watchdog: Arc<dyn Watchdog>) -> Self {
        self.watchdog = watchdog;
        self
    }

    /// Moves every held row one step: checks an open payout, or starts a withdraw when the pool has liquidity.
    pub async fn tick(&self) -> Result<(), String> {
        let started = Instant::now();
        let rows = self
            .wal
            .list_by_status(ResultStatus::HeldAsShares, HELD_ROWS_PER_TICK)
            .await
            .map_err(|error| error.to_string())?;
        if rows.is_empty() {
            return Ok(());
        }
        let held = self.decode_held(rows).await;
        self.log_totals(&held);
        let mut pools = self.pool_slots(&held).await?;

        for mut entry in held {
            // The worker stops this step at its time limit. Thus the step stops between rows, and not during a withdraw call.
            if started.elapsed() > TICK_BUDGET {
                break;
            }
            self.announce(&entry).await;
            if let Err(error) = self.step(&mut entry, &mut pools).await {
                warn!(liq_id = %entry.row.id, "[shares] step failed: {error}");
            }
        }
        Ok(())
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

    /// Returns the pool slots of this tick, from the held rows and the parked rows.
    async fn pool_slots(&self, held: &[HeldRow]) -> Result<PoolSlots, String> {
        let mut rows_by_pool: HashMap<Principal, usize> = HashMap::new();
        for entry in held.iter().filter(|entry| entry.holding.remaining() != 0u8) {
            *rows_by_pool.entry(entry.holding.pool).or_insert(0) += 1;
        }
        let parked = self.parked_holdings().await?;
        // A parked row with shares left is not the interest of another row, so it counts as a row of its pool.
        for holding in parked.holdings.iter().filter(|holding| holding.remaining() != 0u8) {
            *rows_by_pool.entry(holding.pool).or_insert(0) += 1;
        }
        // A parked row with an open withdraw keeps its pool busy, because its payout can still arrive.
        let mut busy: HashSet<Principal> = parked
            .holdings
            .iter()
            .filter(|holding| holding.open.is_some())
            .map(|holding| holding.pool)
            .collect();
        busy.extend(
            held.iter()
                .filter(|entry| entry.holding.open.is_some())
                .map(|entry| entry.holding.pool),
        );
        Ok(PoolSlots {
            rows_by_pool,
            page_is_full: held.len() >= HELD_ROWS_PER_TICK || parked.page_is_full,
            busy,
        })
    }

    /// Moves one held row one step, by the state of its open withdraw.
    /// A row without an open withdraw starts one only when no other row of its pool has one.
    async fn step(&self, entry: &mut HeldRow, pools: &mut PoolSlots) -> Result<(), String> {
        let pool = entry.holding.pool;
        match entry.holding.open.clone() {
            Some(OpenWithdraw::Accepted {
                outflow_id,
                amount,
                after_index,
                at,
            }) => self.check_payout(entry, outflow_id, amount, after_index, at).await,
            Some(OpenWithdraw::Submitting {
                amount,
                shares_before,
                expiry_timestamp,
                ..
            }) => {
                self.resolve_unknown_withdraw(entry, amount, shares_before, expiry_timestamp)
                    .await
            }
            None if pools.busy.contains(&pool) => Ok(()),
            None => {
                let started = self.start_withdraw(entry, pools.only_row(pool)).await;
                // Only a row whose withdraw started takes the pool.
                // A row that waits leaves the pool to the next row.
                if entry.holding.open.is_some() {
                    pools.busy.insert(pool);
                }
                started
            }
        }
    }

    /// Returns the share state of every row that waits for an operator.
    async fn parked_holdings(&self) -> Result<ParkedHoldings, String> {
        let parked = self
            .wal
            .list_by_status(ResultStatus::OperatorRequired, PARKED_ROWS_PER_TICK)
            .await
            .map_err(|error| error.to_string())?;
        let page_is_full = parked.len() >= PARKED_ROWS_PER_TICK;
        if page_is_full {
            warn!("[shares] more than {PARKED_ROWS_PER_TICK} operator rows; a parked share row may be missed");
        }
        let holdings = parked
            .iter()
            .filter_map(|row| decode_receipt_wrapper(row).ok().flatten())
            .filter_map(|wrapper| wrapper.share_holding)
            .collect();
        Ok(ParkedHoldings { holdings, page_is_full })
    }
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
