use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use async_trait::async_trait;
use candid::Principal;
use futures::FutureExt;
use tracing::{debug, error, info, warn};

use super::swap_selection::{Admission, Selection, SwapBatch};
use crate::finalizers::finalizer::{Finalizer, FinalizerError, FinalizerResult, RouteCommit};
use crate::finalizers::liquidation_outcome::{LiquidationOutcome, Profit};
use crate::finalizers::profit_calculator::ProfitCalculator;
use crate::liquidation::collateral_payout_utils::collateral_landed;
use crate::liquidation::funding_policy::SelectedFunding;
use crate::liquidation::lending_queries::refresh_liquidation_receipt;

use crate::persistance::{LiqMetaWrapper, LiqResultRecord, ResultStatus, WalProfitSnapshot, WalStore};
use crate::stage::PipelineStage;
use crate::stages::executor::{ExecutionReceipt, ExecutionStatus};
use crate::utils::now_ts;
use crate::wal::{
    decode_receipt_wrapper, encode_meta, wal_mark_enqueued, wal_mark_inflight, wal_mark_no_route,
    wal_mark_operator_required, wal_mark_operator_required_with_error, wal_mark_permanent_failed,
    wal_mark_retryable_failed, wal_mark_succeeded, wal_mark_unresumable, wal_save_receipt,
};
use crate::watchdog::{Watchdog, WatchdogEvent, noop_watchdog};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::TransferStatus;

pub(crate) const MAX_FINALIZER_ERRORS: i32 = 5;
/// How many times one liquidation may be worked before an operator looks at it.
/// Strikes restart when a row moves again, so only this bounds a row that fails
/// slowly forever (liquidation 1630). A search that finds no route is no work.
pub(crate) const MAX_FINALIZER_ATTEMPTS: i32 = 20;
/// The retry pace of a row with no acceptable swap once its normal budget is spent.
const NO_ROUTE_SLOW_RETRY_SECS: u64 = 30 * 60;
pub(crate) const MAX_RECOVERY_PREPARATION_FAILURES: u32 = 5;
pub(crate) const RECOVERY_PREPARATION_RETRY_SECS: i64 = 30;
/// Maximum safe left-shift for `u64` multipliers in retry backoff.
const MAX_U64_SHIFT: u32 = 63;
/// The batch starts no new row after this, well inside the worker's 300 s stage
/// timeout, which would drop the outcomes of rows already finished.
const BATCH_TIME_BUDGET: std::time::Duration = std::time::Duration::from_secs(180);

/// Why a row was parked for an operator while a venue leg may still hold its funds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CustodyParkReason {
    AttemptBudgetExhausted,
    RetryBudgetExhausted,
    UnresumableCommittedRow,
}

impl CustodyParkReason {
    /// The key the watchdog dedupes alerts on.
    fn pending_step(self) -> &'static str {
        match self {
            Self::AttemptBudgetExhausted => "attempt_budget_exhausted",
            Self::RetryBudgetExhausted => "retry_budget_exhausted",
            Self::UnresumableCommittedRow => "unresumable_committed_row",
        }
    }
}

impl std::fmt::Display for CustodyParkReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AttemptBudgetExhausted => write!(f, "worked {MAX_FINALIZER_ATTEMPTS} times without finishing"),
            Self::RetryBudgetExhausted => write!(f, "after {MAX_FINALIZER_ERRORS} failed finalize attempts"),
            Self::UnresumableCommittedRow => f.write_str("this build cannot resume the committed row"),
        }
    }
}

/// Exponential retry delay with cap: min(max, base * 2^(errors-1)).
fn retry_delay_secs(base: u64, max: u64, error_count: i32) -> u64 {
    if base == 0 {
        return 0;
    }
    let capped_max = max.max(base);
    let exponent = error_count.saturating_sub(1).max(0) as u32;
    let multiplier = if exponent >= MAX_U64_SHIFT {
        u64::MAX
    } else {
        1u64 << exponent
    };
    base.saturating_mul(multiplier).min(capped_max)
}

enum Preparation {
    Swap,
    Recovery,
}

/// A liquidation the stage finished, with the receipt its outcome reports.
type Finished = (FinalizerResult, ExecutionReceipt);

/// Keeps the claim when a failed journal read or write leaves the sweep outcome uncertain.
fn may_have_recovery_sweep(row: &LiqResultRecord) -> bool {
    match decode_receipt_wrapper(row) {
        Ok(Some(meta)) => matches!(
            meta.meta_v2.map(|saved| saved.payload),
            Some(crate::persistance::FinalizerMetaPayload::RecoverySweep(_))
        ),
        _ => true,
    }
}

/// An outcome is published only after its terminal status is durable. A failed
/// write leaves the row to run again, so it is reported once (audit L18).
fn published(
    write: Result<(), String>,
    liq_id: u128,
    result: FinalizerResult,
    receipt: ExecutionReceipt,
) -> Option<Finished> {
    match write {
        Ok(()) => Some((result, receipt)),
        Err(error) => {
            warn!(
                "[finalize] terminal WAL write failed; outcome not published yet liq_id={} err={}",
                liq_id, error
            );
            None
        }
    }
}

//
// FinalizeStage: pipeline stage over a concrete Finalizer
//
pub struct FinalizeStage<F, D, P, A>
where
    F: Finalizer,
    D: WalStore,
    P: ProfitCalculator,
    A: PipelineAgent,
{
    pub wal: Arc<D>,
    pub finalizer: Arc<F>,
    pub profit_calc: Arc<P>,
    pub agent: Arc<A>,
    pub lending_canister: Principal,
    /// Base retry delay for retryable finalizer failures, in seconds.
    pub cex_retry_base_secs: u64,
    /// Maximum retry delay cap for retryable finalizer failures, in seconds.
    pub cex_retry_max_secs: u64,
    /// Escalation channel for rows this stage removes from the runnable queue
    /// while a venue may still hold their funds.
    pub watchdog: Arc<dyn Watchdog>,
    /// Parks each settled row with its collateral kept, instead of selling it.
    /// Only a simulator build with no venue sets it.
    pub retain_collateral: bool,
    selection: Option<Selection>,
}

#[async_trait]
impl<F: Finalizer, D: WalStore, P: ProfitCalculator, A: PipelineAgent> RouteCommit for FinalizeStage<F, D, P, A> {
    async fn check_hop(&self, id: &str, ledger: Principal, amount: &candid::Nat) -> Result<(), String> {
        let selection = self.selection.as_ref().ok_or("Trader accounting unavailable")?;
        let funds = selection
            .funds(self.agent.as_ref(), ledger)
            .await
            .map_err(|e| e.to_string())?;
        if funds.covers_hop(id, amount) {
            Ok(())
        } else {
            Err(format!("Trader cannot cover the intermediate debit on {ledger}"))
        }
    }

    async fn commit(&self, row: &mut LiqResultRecord, plan: &LiqMetaWrapper) -> Result<(), FinalizerError> {
        let Some(selection) = &self.selection else {
            #[cfg(test)]
            return (self.wal.as_ref() as &dyn WalStore).commit(row, plan).await;
            #[cfg(not(test))]
            return Err(FinalizerError::TraderUnavailable(
                "Trader accounting unavailable".into(),
            ));
        };
        match selection.commit(self.agent.as_ref(), row, plan).await? {
            Admission::Affordable => Ok(()),
            Admission::Waiting => Err(FinalizerError::TraderUnavailable(
                "Trader balance changed while quoting".into(),
            )),
            Admission::Parked(details) => {
                if let Some(result) = &plan.receipt.liquidation_result {
                    self.alert_operator(&plan.receipt, result.id, "Trader shortfall", details.clone())
                        .await;
                }
                Err(FinalizerError::TraderUnavailable(details))
            }
        }
    }
}

impl<F, D, P, A> FinalizeStage<F, D, P, A>
where
    F: Finalizer,
    D: WalStore,
    P: ProfitCalculator,
    A: PipelineAgent,
{
    pub fn new(
        wal: Arc<D>,
        finalizer: Arc<F>,
        profit_calc: Arc<P>,
        agent: Arc<A>,
        lending_canister: Principal,
        cex_retry_base_secs: u64,
        cex_retry_max_secs: u64,
    ) -> Self {
        Self {
            wal,
            finalizer,
            profit_calc,
            agent,
            lending_canister,
            cex_retry_base_secs,
            cex_retry_max_secs,
            watchdog: noop_watchdog(),
            retain_collateral: false,
            selection: None,
        }
    }

    pub(crate) fn with_trader(mut self, trader: Principal) -> Self
    where
        D: crate::accounting::trader::TraderJournal + 'static,
    {
        self.selection = Some(Selection::new(self.wal.clone(), trader));
        self
    }

    pub fn with_watchdog(mut self, watchdog: Arc<dyn Watchdog>) -> Self {
        self.watchdog = watchdog;
        self
    }

    pub fn with_retained_collateral(mut self, retain_collateral: bool) -> Self {
        self.retain_collateral = retain_collateral;
        self
    }

    async fn update_receipt_meta(&self, liq_id: &str, receipt: &ExecutionReceipt) -> Result<(), String> {
        match self.wal.get_result(liq_id).await.map_err(|e| e.to_string())? {
            Some(row) => wal_save_receipt(&*self.wal, row, receipt, true).await,
            None => Ok(()),
        }
    }

    async fn alert_operator(&self, receipt: &ExecutionReceipt, liq_id: u128, pending_step: &str, details: String) {
        self.watchdog
            .notify(WatchdogEvent::OperatorRequired {
                execution_id: liq_id.to_string(),
                venue: "finalizer".to_string(),
                pending_step: pending_step.to_string(),
                owner: receipt.request.liquidation.borrower.to_text(),
                details,
            })
            .await;
    }

    /// Escalates a liquidation parked while a venue leg may still hold the funds.
    ///
    /// The venue itself is not known here -- this stage is generic over the
    /// finalizer -- but the tagged error carries the venue and leg, so it goes
    /// in `details` while `venue` names the component that made the decision.
    async fn escalate_custody_park(
        &self,
        receipt: &ExecutionReceipt,
        liq_id: u128,
        reason: CustodyParkReason,
        error: &str,
    ) {
        let details = format!(
            "Liquidation {liq_id} was parked ({reason}) while a venue leg may still hold its funds. It will not be retried automatically. Last error: {error}"
        );
        self.alert_operator(receipt, liq_id, reason.pending_step(), details)
            .await;
    }

    /// Notifies when route retries start or slow down, including the recovery deadline and last error.
    async fn notify_route_failure(&self, receipt: &ExecutionReceipt, liq_id: u128, attempt: i32, error: &str) {
        let pace = if attempt >= MAX_FINALIZER_ERRORS {
            format!(
                "Retries have slowed to every {} minutes.",
                NO_ROUTE_SLOW_RETRY_SECS / 60
            )
        } else {
            "Automatic retries have started.".to_string()
        };
        let details = format!(
            "Liquidation {liq_id} found no acceptable swap (failed search {attempt}). {pace} \
             After two hours from the first failure, collateral is swept to recovery. Last error: {error}"
        );
        self.watchdog
            .notify(WatchdogEvent::RouteSearchFailed {
                liquidation_id: liq_id.to_string(),
                borrower: receipt.request.liquidation.borrower.to_text(),
                attempt,
                details,
            })
            .await;
    }

    /// Parks a row whose WAL meta cannot be interpreted. The row is already
    /// unusable, so a failure to mark it is logged rather than propagated.
    async fn quarantine_row(&self, row_id: &str, error: String) {
        if let Err(mark_error) = wal_mark_permanent_failed(&*self.wal, row_id, error.clone()).await {
            warn!("Failed to quarantine malformed WAL row {}: {}", row_id, mark_error);
        }
        error!("[finalize] quarantined malformed WAL row {}: {}", row_id, error);
    }

    /// Records the PnL of one finished liquidation.
    ///
    /// The committed receipt is deliberately left alone. Callers pass their own
    /// copy, and the permanent-failure path hands over one whose status has been
    /// rewritten to `SwapFailed` for reporting. Persisting that copy would
    /// overwrite the execution outcome the row is replanned from, so a requeued
    /// row could never be finalized again. A receipt that genuinely changed is
    /// already journalled by `update_receipt_meta`.
    async fn persist_profit_snapshot(
        &self,
        liq_id: &str,
        receipt: &ExecutionReceipt,
        expected_profit: i128,
        profit: Profit,
    ) -> Result<(), String> {
        let row = self.wal.get_result(liq_id).await.map_err(|e| e.to_string())?;
        let Some(mut row) = row else {
            return Err(format!("missing WAL row for liq_id {liq_id}"));
        };

        let mut wrapper = decode_receipt_wrapper(&row)?.unwrap_or(LiqMetaWrapper::new(receipt.clone()));
        wrapper.profit_snapshot = Some(WalProfitSnapshot {
            expected_profit_raw: expected_profit.to_string(),
            realized_profit_raw: profit.realized().map(|value| value.to_string()),
            estimated_profit_raw: profit.estimated().map(|value| value.to_string()),
            debt_symbol: receipt.request.debt_asset.symbol().to_string(),
            debt_decimals: receipt.request.debt_asset.decimals(),
            updated_at: now_ts(),
        });

        encode_meta(&mut row, &wrapper)?;
        row.updated_at = now_ts();
        self.wal.upsert_result(row).await.map_err(|e| e.to_string())
    }

    /// Rows with a readable receipt and liquidation result. Any other row is
    /// quarantined, so it cannot block the rest.
    async fn decode_rows(&self, rows: Vec<LiqResultRecord>) -> Vec<(LiqResultRecord, LiqMetaWrapper)> {
        let mut decoded = Vec::with_capacity(rows.len());
        for row in rows {
            let meta = decode_receipt_wrapper(&row)
                .and_then(|meta| meta.ok_or_else(|| format!("receipt not found in WAL meta_json for {}", row.id)));
            match meta {
                Ok(meta) if meta.receipt.liquidation_result.is_some() => decoded.push((row, meta)),
                Ok(_) => {
                    let error = format!("missing liquidation_result for WAL id {}", row.id);
                    self.quarantine_row(&row.id, error).await;
                }
                Err(error) => self.quarantine_row(&row.id, error).await,
            }
        }
        decoded
    }

    /// One row through the stage. `Some` is a finished liquidation whose
    /// terminal status is durable, ready to publish.
    async fn finalize_row(
        &self,
        row: &LiqResultRecord,
        mut receipt: ExecutionReceipt,
        requires_swap: bool,
        batch: &mut SwapBatch,
    ) -> Result<Option<Finished>, String> {
        let liq = receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| "missing liquidation_result in receipt".to_string())?;
        let liq_id = liq.id;
        // A share payout, or a share request that seized nothing, has no collateral transfer to wait for.
        let refreshed = !collateral_landed(&receipt.request, liq);
        if refreshed {
            self.refresh_liquidation(&row.id, liq_id, &mut receipt).await;
        }

        let liq = receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| "missing liquidation_result in receipt".to_string())?;
        if !collateral_landed(&receipt.request, liq) {
            info!(
                "[finalize] ⏳ collateral_tx status={:?} liq_id={}",
                liq.collateral_tx.status, liq_id
            );
            return Ok(None);
        }
        // The liquidation is real, but selling the collateral is outside this workbench
        // phase. The row parks for an operator instead of reporting a swap and a profit.
        if self.retain_collateral {
            if matches!(liq.change_tx.status, TransferStatus::Success) {
                match wal_mark_operator_required_with_error(
                    &*self.wal,
                    &row.id,
                    crate::simulator::RETAINED_COLLATERAL.to_string(),
                )
                .await
                {
                    Ok(()) => info!("[finalize] simulator kept the collateral of liq_id={}", liq_id),
                    Err(error) => warn!("Failed to park simulator WAL row {}: {}", row.id, error),
                }
            }
            return Ok(None);
        }

        debug!(
            "[finalize] 🧾 executing receipt: liq_id={} debt_asset={} collateral_asset={} debt_repaid={} collateral_received={} swap={} swap_pay={} swap_recv={}",
            liq_id,
            receipt.request.debt_asset.symbol(),
            receipt.request.collateral_asset.symbol(),
            liq.amounts.debt_repaid,
            liq.amounts.collateral_received,
            requires_swap,
            receipt.request.collateral_asset.symbol(),
            receipt.request.debt_asset.symbol()
        );

        // A liquidation that seized nothing finishes here, also when the strategy planned a swap for it.
        if !requires_swap || liq.amounts.paid_nothing() {
            self.refresh_pending_change(&row.id, liq_id, &mut receipt, refreshed)
                .await;
            let result = FinalizerResult::finished_without_swap(Some("none".to_string()), None);
            let write = wal_mark_succeeded(&*self.wal, &row.id).await;
            return Ok(published(write, liq_id, result, receipt));
        }
        let wrapper = decode_receipt_wrapper(row)?;
        if row.attempt >= MAX_FINALIZER_ATTEMPTS {
            let err_msg = format!(
                "liquidation was worked {MAX_FINALIZER_ATTEMPTS} times without finishing; last error: {}",
                row.last_error.as_deref().unwrap_or("none recorded")
            );
            self.park_custody(
                row,
                liq_id,
                &receipt,
                CustodyParkReason::AttemptBudgetExhausted,
                &err_msg,
            )
            .await;
            return Ok(None);
        }
        if self.retry_not_due(row, liq_id, wrapper.as_ref()) {
            return Ok(None);
        }
        if let Some(meta) = wrapper.as_ref().filter(|meta| Selection::needs_budget(meta))
            && let Some(selection) = &self.selection
        {
            match selection
                .preflight(self.agent.as_ref(), row, &receipt, meta, batch)
                .await
            {
                Ok(Admission::Affordable) => {}
                Ok(Admission::Waiting) => return Ok(None),
                Ok(Admission::Parked(details)) => {
                    warn!(%liq_id, "{details}");
                    self.alert_operator(&receipt, liq_id, "Trader shortfall", details).await;
                    return Ok(None);
                }
                Err(FinalizerError::TraderUnavailable(reason)) => return Err(reason),
                Err(error) => return Ok(self.handle_error(row, liq_id, error, receipt).await),
            }
        } else {
            wal_mark_inflight(&*self.wal, &row.id).await?;
        }
        self.refresh_pending_change(&row.id, liq_id, &mut receipt, refreshed)
            .await;
        Ok(match self.run_finalizer(liq_id, &receipt).await {
            Ok(result) => self.handle_result(row, liq_id, result, receipt).await,
            Err(FinalizerError::TraderUnavailable(reason)) => {
                warn!(%liq_id, %reason, "Deferring uncommitted swap");
                None
            }
            Err(error) => self.handle_error(row, liq_id, error, receipt).await,
        })
    }

    /// A row whose collateral settled at once is read only here, so this is where
    /// its pending change can land. It runs only for a row this cycle works.
    async fn refresh_pending_change(
        &self,
        row_id: &str,
        liq_id: u128,
        receipt: &mut ExecutionReceipt,
        refreshed: bool,
    ) {
        if matches!(receipt.request.funding, SelectedFunding::Supply { .. }) {
            return;
        }
        let change_pending = receipt
            .liquidation_result
            .as_ref()
            .is_some_and(|liq| matches!(liq.change_tx.status, TransferStatus::Pending));
        if change_pending && !refreshed {
            self.refresh_liquidation(row_id, liq_id, receipt).await;
        }
    }

    /// Asks the pool again while the collateral transfer is open, and saves a
    /// receipt that changed.
    async fn refresh_liquidation(&self, row_id: &str, liq_id: u128, receipt: &mut ExecutionReceipt) {
        match refresh_liquidation_receipt(self.agent.as_ref(), &self.lending_canister, receipt).await {
            Ok(true) => {
                if let Err(err) = self.update_receipt_meta(row_id, receipt).await {
                    warn!("Failed to update WAL meta for liq_id {}: {}", liq_id, err);
                }
            }
            Ok(false) => {}
            Err(err) => warn!("[finalize] liquidation refresh failed liq_id={} err={}", liq_id, err),
        }
    }

    /// True while a failed row waits out its backoff, so thin books are not thrashed.
    fn retry_not_due(&self, row: &LiqResultRecord, liq_id: u128, wrapper: Option<&LiqMetaWrapper>) -> bool {
        if row.status != ResultStatus::FailedRetryable {
            return false;
        }
        let recorded_errors = row.error_count.max(1);
        // Waits after a failed recovery preparation even when the route-search period expired.
        let delay_secs = if wrapper.is_some_and(|wrapper| {
            wrapper.last_retry_reason == Some(crate::persistance::FinalizerRetryReason::RecoveryPreparation)
        }) {
            RECOVERY_PREPARATION_RETRY_SECS as u64
        } else if wrapper.is_some_and(|wrapper| wrapper.route_search_expired(now_ts())) {
            return false;
        } else if recorded_errors >= MAX_FINALIZER_ERRORS {
            NO_ROUTE_SLOW_RETRY_SECS
        } else {
            retry_delay_secs(self.cex_retry_base_secs, self.cex_retry_max_secs, recorded_errors)
        };
        let due_at = row.updated_at.saturating_add(delay_secs.min(i64::MAX as u64) as i64);
        let now = now_ts();
        if now >= due_at {
            return false;
        }
        debug!(
            "[finalize] ⏳ retry backoff liq_id={} errors={} delay={}s remaining={}s",
            liq_id,
            recorded_errors,
            delay_secs,
            due_at.saturating_sub(now)
        );
        true
    }

    async fn run_finalizer(&self, liq_id: u128, receipt: &ExecutionReceipt) -> Result<FinalizerResult, FinalizerError> {
        // A panic in one row must not abort the batch. Without this the
        // unwind escapes `process()` entirely, taking export, heartbeat and
        // every remaining row with it -- and `tokio::time::timeout` does not
        // catch panics, so a deterministic one would repeat every cycle.
        AssertUnwindSafe(self.finalizer.finalize_with(&*self.wal, receipt.clone(), self))
            .catch_unwind()
            .await
            .unwrap_or_else(|panic| {
                let detail = panic
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown panic".to_string());
                error!("[finalize] 💥 finalizer panicked liq_id={} detail={}", liq_id, detail);
                // A panic says nothing about whether a retry would succeed.
                Err(FinalizerError::Retryable(format!("finalizer panicked: {detail}")))
            })
    }

    async fn handle_result(
        &self,
        row: &LiqResultRecord,
        liq_id: u128,
        result: FinalizerResult,
        receipt: ExecutionReceipt,
    ) -> Option<Finished> {
        if result.operator_required {
            match wal_mark_operator_required(&*self.wal, &row.id).await {
                Err(error) => warn!("Failed to park operator-required WAL row {}: {}", row.id, error),
                Ok(()) => warn!(
                    "[finalize] operator reconciliation required liq_id={} reason={}",
                    liq_id,
                    result.reason.as_deref().unwrap_or("unspecified")
                ),
            }
            return None;
        }
        if result.finalized {
            let write = wal_mark_succeeded(&*self.wal, &row.id).await;
            return published(write, liq_id, result, receipt);
        }
        if let Err(error) = wal_mark_enqueued(&*self.wal, &row.id).await {
            warn!("Failed to re-enqueue unfinished WAL row {}: {}", row.id, error);
        }
        None
    }

    /// The error variant decides the row's fate; the attempt count decides
    /// when a retryable error has spent its budget.
    async fn handle_error(
        &self,
        row: &LiqResultRecord,
        liq_id: u128,
        error: FinalizerError,
        receipt: ExecutionReceipt,
    ) -> Option<Finished> {
        // Rechecks the saved plan because a new commitment resets the route-search strikes.
        let stored = if row.error_count + 1 >= MAX_FINALIZER_ERRORS {
            self.wal.get_result(&row.id).await.ok().flatten()
        } else {
            None
        };
        let attempt = stored.as_ref().unwrap_or(row).error_count + 1;
        let exhausted = attempt >= MAX_FINALIZER_ERRORS;
        let error = match error {
            FinalizerError::Retryable(reason)
                if exhausted
                    && (stored.as_ref().is_none_or(may_have_recovery_sweep) || may_have_recovery_sweep(row)) =>
            {
                FinalizerError::VenueCustody(reason)
            }
            other => other,
        };
        let err_msg = error.message().to_string();
        warn!(
            "[finalize] finalization failed liq_id={} kind={} attempt={} err={}",
            liq_id,
            error.kind(),
            attempt,
            err_msg
        );

        match error {
            FinalizerError::InvalidRoute(_) => {
                match wal_mark_operator_required_with_error(&*self.wal, &row.id, err_msg.clone()).await {
                    Ok(()) => self.alert_operator(&receipt, liq_id, "route_admission", err_msg).await,
                    Err(failure) => self.alert_journal_failure(&receipt, liq_id, &failure).await,
                }
                None
            }
            FinalizerError::Unresumable(_) => {
                // This build cannot read the committed row. The
                // liquidation is not wrong, so it must not be failed:
                // park it where an operator can see it, exactly as
                // startup does for the same condition.
                if let Err(mark_error) = wal_mark_unresumable(&*self.wal, &row.id, err_msg.clone()).await {
                    warn!("Failed to park unresumable WAL row {}: {}", row.id, mark_error);
                }
                error!(
                    "[finalize] 🅿️ committed row cannot be resumed by this build; parked for operator liq_id={} err={}",
                    liq_id, err_msg
                );
                self.escalate_custody_park(&receipt, liq_id, CustodyParkReason::UnresumableCommittedRow, &err_msg)
                    .await;
                None
            }
            FinalizerError::BadDebtAmountFloor(_) if receipt.request.liquidation.buy_bad_debt => {
                let reason = format!("bad debt finalizer amount floor accepted: {}", err_msg);
                let result = FinalizerResult::finished_without_swap(None, Some(reason));
                let write = wal_mark_succeeded(&*self.wal, &row.id).await;
                published(write, liq_id, result, receipt)
            }
            FinalizerError::VenueCustody(_) if exhausted => {
                self.park_custody(row, liq_id, &receipt, CustodyParkReason::RetryBudgetExhausted, &err_msg)
                    .await;
                None
            }
            FinalizerError::NoRoute(_) => {
                self.retry_no_route(row, liq_id, attempt, &receipt, &err_msg).await;
                None
            }
            FinalizerError::RoutePersistence(_) | FinalizerError::RecoveryPreparation(_) => {
                let recovering_tokens = receipt.liquidation_result.as_ref().is_some_and(|result| {
                    crate::liquidation::collateral_payout_utils::recovery_ledger(&receipt.request, result).is_some()
                });
                let step = if matches!(error, FinalizerError::RecoveryPreparation(_)) || recovering_tokens {
                    Preparation::Recovery
                } else {
                    Preparation::Swap
                };
                if let Err(failure) = self.retry_preparation(row, liq_id, &receipt, &err_msg, step).await {
                    self.alert_journal_failure(&receipt, liq_id, &failure).await;
                }
                None
            }
            FinalizerError::Permanent(_) | FinalizerError::BadDebtAmountFloor(_) => {
                self.fail_permanently(row, liq_id, receipt, err_msg).await
            }
            _ if exhausted => self.fail_permanently(row, liq_id, receipt, err_msg).await,
            _ => {
                if let Err(error) = wal_mark_retryable_failed(&*self.wal, row, err_msg).await {
                    warn!("Failed to mark WAL row {} retryable: {}", row.id, error);
                }
                None
            }
        }
    }

    /// A budget is spent, but a venue leg may still
    /// hold this liquidation's funds. Failing permanently
    /// would drop the row out of the runnable queue and
    /// leave that custody with nothing tracking it, so park
    /// it for an operator instead. Parking is terminal until
    /// someone requeues the row, which is deliberate: the
    /// venue side has to be understood before a retry.
    async fn park_custody(
        &self,
        row: &LiqResultRecord,
        liq_id: u128,
        receipt: &ExecutionReceipt,
        reason: CustodyParkReason,
        err_msg: &str,
    ) {
        match wal_mark_operator_required_with_error(&*self.wal, &row.id, err_msg.to_string()).await {
            Err(error) => warn!("Failed to park custody-holding WAL row {}: {}", row.id, error),
            Ok(()) => error!(
                "[finalize] 🅿️ parked for operator ({}) liq_id={} err={}",
                reason, liq_id, err_msg
            ),
        }
        // A parked row produces no finalized outcome, so it
        // reaches neither the CSV export nor the
        // liquidation-finalized notification. Without this
        // the only trace of stranded custody is a log line.
        self.escalate_custody_park(receipt, liq_id, reason, err_msg).await;
    }

    /// Alerts immediately when the journal cannot even save the retry or parking decision.
    async fn alert_journal_failure(&self, receipt: &ExecutionReceipt, liq_id: u128, failure: &str) {
        let details = format!("Could not save the retry or park liquidation {liq_id}. Check the journal. {failure}");
        warn!("{details}");
        self.alert_operator(receipt, liq_id, "route_journal_unavailable", details)
            .await;
    }

    /// Counts preparation failures separately from unsuccessful route searches.
    async fn retry_preparation(
        &self,
        row: &LiqResultRecord,
        liq_id: u128,
        receipt: &ExecutionReceipt,
        error: &str,
        step: Preparation,
    ) -> Result<(), String> {
        let mut stored = self
            .wal
            .get_result(&row.id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("missing WAL row {}", row.id))?;
        let mut wrapper =
            decode_receipt_wrapper(&stored)?.ok_or_else(|| format!("missing receipt wrapper for {}", row.id))?;
        if !Selection::needs_budget(&wrapper)
            || !matches!(
                stored.status,
                ResultStatus::Enqueued | ResultStatus::FailedRetryable | ResultStatus::InFlight
            )
        {
            return Ok(());
        }
        let (exhausted, alert, operation) = match step {
            Preparation::Swap => {
                if wrapper.last_retry_reason.take().is_some() {
                    stored.error_count = 0;
                }
                stored.error_count = stored.error_count.saturating_add(1);
                (
                    stored.error_count >= MAX_FINALIZER_ERRORS,
                    "route_admission",
                    "save its swap route",
                )
            }
            Preparation::Recovery => {
                wrapper.recovery_preparation_failures = wrapper.recovery_preparation_failures.saturating_add(1);
                wrapper.last_retry_reason = Some(crate::persistance::FinalizerRetryReason::RecoveryPreparation);
                (
                    wrapper.recovery_preparation_failures >= MAX_RECOVERY_PREPARATION_FAILURES,
                    "recovery_preparation_exhausted",
                    "prepare its recovery transfer",
                )
            }
        };
        let details = if exhausted {
            format!(
                "Liquidation {liq_id} could not {operation} and was parked for an operator. No transfer was submitted. Last error: {error}"
            )
        } else {
            error.to_string()
        };
        stored.status = if exhausted {
            ResultStatus::OperatorRequired
        } else {
            ResultStatus::FailedRetryable
        };
        stored.last_error = Some(details.clone());
        stored.updated_at = now_ts();
        encode_meta(&mut stored, &wrapper)?;
        self.wal
            .upsert_result(stored)
            .await
            .map_err(|error| error.to_string())?;
        if exhausted {
            self.alert_operator(receipt, liq_id, alert, details)
                .await;
        }
        Ok(())
    }

    /// Retries a route search within its two-hour period, slowing down after repeated misses.
    async fn retry_no_route(
        &self,
        row: &LiqResultRecord,
        liq_id: u128,
        attempt: i32,
        receipt: &ExecutionReceipt,
        err_msg: &str,
    ) {
        let first_failure = match wal_mark_no_route(&*self.wal, &row.id, err_msg.to_string()).await {
            Ok(first_failure) => first_failure,
            Err(error) => {
                warn!("Failed to mark WAL row {} for a retry: {}", row.id, error);
                return;
            }
        };
        if first_failure || attempt == MAX_FINALIZER_ERRORS {
            self.notify_route_failure(receipt, liq_id, attempt, err_msg).await;
        }
    }

    /// Fails the row for good and reports it as `SwapFailed`.
    async fn fail_permanently(
        &self,
        row: &LiqResultRecord,
        liq_id: u128,
        receipt: ExecutionReceipt,
        err_msg: String,
    ) -> Option<Finished> {
        let write = wal_mark_permanent_failed(&*self.wal, &row.id, err_msg.clone()).await;
        let mut failed_receipt = receipt;
        failed_receipt.status = ExecutionStatus::SwapFailed(format!("finalizer permanent failure: {}", err_msg));
        let result = FinalizerResult::finished_without_swap(None, Some(err_msg));
        published(write, liq_id, result, failed_receipt)
    }

    /// The outcome of one finished liquidation, with its PnL saved on the row.
    async fn record_outcome(
        &self,
        row: &LiqResultRecord,
        result: FinalizerResult,
        receipt: ExecutionReceipt,
        requires_swap: bool,
    ) -> Result<LiquidationOutcome, String> {
        let req = &receipt.request;
        let liq = receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| format!("missing liquidation_result for request: {:?}", req))?;

        let round_trip_secs = result.finalized.then(|| now_ts().saturating_sub(row.created_at));
        let expected_profit = self.profit_calc.expected(req, Some(liq));
        let profit = if !requires_swap && liq.collateral_share_receiver.is_some() && !liq.amounts.paid_nothing() {
            let holding = decode_receipt_wrapper(row)?
                .and_then(|meta| meta.share_holding)
                .ok_or("missing share settlement for no-swap liquidation")?;
            let mut estimate = liq.clone();
            estimate.amounts.collateral_received = holding.net_withdrawals() + holding.retained;
            Profit::Estimated(self.profit_calc.realized(req, &estimate, None))
        } else {
            Profit::Realized(self.profit_calc.realized(req, liq, result.swap_result.as_ref()))
        };

        if let Err(err) = self
            .persist_profit_snapshot(&row.id, &receipt, expected_profit, profit)
            .await
        {
            warn!("Failed to persist WAL profit snapshot for liq_id {}: {}", liq.id, err);
        }

        Ok(LiquidationOutcome {
            request: req.clone(),
            execution_receipt: receipt.clone(),
            finalizer_result: result,
            status: receipt.status.clone(),
            expected_profit,
            profit,
            round_trip_secs,
        })
    }
}

#[async_trait]
impl<'a, F, D, P, A> PipelineStage<'a, (), Vec<LiquidationOutcome>> for FinalizeStage<F, D, P, A>
where
    F: Finalizer + Sync + Send,
    D: WalStore + Sync + Send,
    P: ProfitCalculator + Sync + Send,
    A: PipelineAgent + Sync + Send,
{
    async fn process(&self, _: &'a ()) -> Result<Vec<LiquidationOutcome>, String> {
        let mut rows = self.wal.get_pending(100).await.map_err(|e| e.to_string())?;
        if let Some(selection) = &self.selection {
            selection.extend(&*self.wal, &mut rows).await?;
        }
        let mut rows = self.decode_rows(rows).await;
        if self.selection.is_some() {
            Selection::order(&mut rows);
        }
        let mut batch = SwapBatch::default();
        debug!(count = rows.len(), "Finalizing pending rows");

        // Each row runs on its own. A row that fails or is not reached stays in
        // the WAL for the next cycle, and the finished rows keep their outcomes.
        let started = std::time::Instant::now();
        let mut finished = vec![];
        for (row, wrapper) in rows {
            if started.elapsed() > BATCH_TIME_BUDGET {
                warn!("[finalize] batch time budget spent; the rest of the batch waits for the next cycle");
                break;
            }
            let requires_swap = Selection::requires_swap(&wrapper);
            match self
                .finalize_row(&row, wrapper.receipt, requires_swap, &mut batch)
                .await
            {
                Ok(Some(done)) => finished.push((row, done, requires_swap)),
                Ok(None) => {}
                Err(error) => warn!("[finalize] row {} waits for the next cycle: {error}", row.id),
            }
        }

        let mut outcomes = Vec::with_capacity(finished.len());
        for (row, (result, receipt), requires_swap) in finished {
            match self.record_outcome(&row, result, receipt, requires_swap).await {
                Ok(outcome) => outcomes.push(outcome),
                Err(error) => warn!("[finalize] no outcome for row {}: {error}", row.id),
            }
        }
        Ok(outcomes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::executors::executor::ExecutorRequest;
    use crate::finalizers::finalizer::{Finalizer, FinalizerResult};
    use crate::finalizers::profit_calculator::SimpleProfitCalculator;
    use crate::persistance::{
        FinalizerDecisionSnapshot, LiqMetaWrapper, LiqResultRecord, MockWalStore, ResultStatus, WalProfitSnapshot,
    };
    use crate::stages::executor::ExecutionStatus;
    use crate::swappers::model::SwapRequest;
    use candid::{Encode, Nat};
    use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
    use liquidium_pipeline_core::tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount};
    use liquidium_pipeline_core::types::protocol_types::{
        AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, ProtocolError,
        TransferStatus, TxStatus,
    };
    use mockall::predicate::eq;
    use std::sync::{Arc, Mutex};

    /// Captures operator escalations as `(execution_id, pending_step, details)`.
    #[derive(Default)]
    struct RecordingWatchdog(Mutex<Vec<(String, String, String)>>);

    impl RecordingWatchdog {
        fn operator_alerts(&self) -> Vec<(String, String, String)> {
            self.0.lock().expect("watchdog lock").clone()
        }
    }

    #[async_trait::async_trait]
    impl Watchdog for RecordingWatchdog {
        async fn notify(&self, event: WatchdogEvent<'_>) {
            let alert = match event {
                WatchdogEvent::OperatorRequired {
                    execution_id,
                    pending_step,
                    details,
                    ..
                } => (execution_id, pending_step, details),
                WatchdogEvent::RouteSearchFailed {
                    liquidation_id,
                    attempt,
                    details,
                    ..
                } => (liquidation_id, format!("route_search_failed_{attempt}"), details),
                _ => return,
            };
            self.0.lock().expect("watchdog lock").push(alert);
        }
    }

    #[derive(Clone)]
    struct NoopFinalizer {
        calls: Arc<Mutex<usize>>,
    }

    #[async_trait::async_trait]
    impl Finalizer for NoopFinalizer {
        async fn finalize_with(
            &self,
            _: &dyn WalStore,
            _: ExecutionReceipt,
            _: &dyn RouteCommit,
        ) -> Result<FinalizerResult, FinalizerError> {
            let mut calls = self.calls.lock().unwrap();
            *calls += 1;
            Ok(FinalizerResult {
                swap_result: None,
                finalized: true,
                operator_required: false,
                swapper: Some("noop".to_string()),
                reason: None,
                unswapped: None,
            })
        }
    }

    #[derive(Clone)]
    struct ErrorFinalizer {
        error: FinalizerError,
    }

    struct OperatorRequiredFinalizer;

    #[async_trait::async_trait]
    impl Finalizer for OperatorRequiredFinalizer {
        async fn finalize_with(
            &self,
            _: &dyn WalStore,
            _: ExecutionReceipt,
            _: &dyn RouteCommit,
        ) -> Result<FinalizerResult, FinalizerError> {
            Ok(FinalizerResult {
                swap_result: None,
                finalized: false,
                operator_required: true,
                swapper: Some("mexc".to_string()),
                reason: Some("ambiguous MEXC submission".to_string()),
                unswapped: None,
            })
        }
    }

    #[async_trait::async_trait]
    impl Finalizer for ErrorFinalizer {
        async fn finalize_with(
            &self,
            _: &dyn WalStore,
            _: ExecutionReceipt,
            _: &dyn RouteCommit,
        ) -> Result<FinalizerResult, FinalizerError> {
            Err(self.error.clone())
        }
    }

    /// A stage with the default test tunables and an agent that is never called.
    fn test_stage<F: Finalizer>(
        wal: MockWalStore,
        finalizer: F,
    ) -> FinalizeStage<F, MockWalStore, SimpleProfitCalculator, MockPipelineAgent> {
        FinalizeStage::new(
            Arc::new(wal),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            5,
            120,
        )
    }

    fn make_request() -> ExecutorRequest {
        let debt_asset = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ckBTC".to_string(),
            decimals: 8,
            fee: Nat::from(1_000u64),
        };
        let collateral_asset = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ckUSDT".to_string(),
            decimals: 6,
            fee: Nat::from(1_000u64),
        };
        ExecutorRequest {
            funding: Default::default(),
            liquidation: LiquidationRequest {
                borrower: Principal::anonymous(),
                debt_pool_id: Principal::anonymous(),
                collateral_pool_id: Principal::anonymous(),
                debt_amount: Nat::from(0u32),
                receiver_address: Principal::anonymous(),
                buy_bad_debt: false,
                collateral_share_receiver: None,
            },
            swap_args: None,
            debt_asset,
            collateral_asset,
            expected_profit: 0,
            ref_price: Nat::from(0u8),
            debt_ref_price: Nat::from(0u8),
            ref_price_at: 0,
            debt_approval_needed: false,
            min_collateral_amount: Nat::from(0u8),
        }
    }

    fn make_liq_result(liq_id: u128, collateral_status: TransferStatus, ts: u64) -> LiquidationResult {
        LiquidationResult {
            supply_funding: None,
            id: liq_id,
            amounts: LiquidationAmounts {
                // 1 ckUSDT, the amount of `make_swap_request`. A row that seized nothing never swaps.
                collateral_received: Nat::from(1_000_000u32),
                debt_repaid: Nat::from(0u32),
                collateral_received_as_shares_native: None,
            },
            collateral_asset: AssetType::Unknown,
            debt_asset: AssetType::Unknown,
            status: LiquidationStatus::Success,
            timestamp: ts,
            // Settled, so a row is not re-read for its change; the test for
            // that re-read builds its own.
            change_tx: TxStatus {
                tx_id: None,
                status: TransferStatus::Success,
            },
            collateral_tx: TxStatus {
                tx_id: None,
                status: collateral_status,
            },
            collateral_share_receiver: None,
        }
    }

    fn make_swap_request(request: &ExecutorRequest) -> SwapRequest {
        SwapRequest {
            pay_asset: request.collateral_asset.asset_id(),
            pay_amount: ChainTokenAmount::from_formatted(request.collateral_asset.clone(), 1.0),
            receive_asset: request.debt_asset.asset_id(),
            receive_address: Some("dest".to_string()),
            max_slippage_bps: Some(100),
            venue_hint: None,
        }
    }

    fn make_swapping_receipt(liq_id: u128) -> ExecutionReceipt {
        let mut request = make_request();
        request.swap_args = Some(make_swap_request(&request));
        ExecutionReceipt {
            request,
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success, 0)),
            status: ExecutionStatus::Success,
            change_received: true,
        }
    }

    fn make_row(liq_id: u128, receipt: ExecutionReceipt) -> LiqResultRecord {
        let mut row = LiqResultRecord {
            id: liq_id.to_string(),
            status: ResultStatus::Enqueued,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: 0,
            updated_at: 0,
            meta_json: "{}".to_string(),
        };
        let wrapper = LiqMetaWrapper::new(receipt);
        encode_meta(&mut row, &wrapper).expect("encode_meta should succeed");
        row
    }

    #[tokio::test]
    async fn malformed_row_is_quarantined_without_blocking_valid_rows() {
        let malformed_id = "malformed-row".to_string();
        let malformed = LiqResultRecord {
            id: malformed_id.clone(),
            status: ResultStatus::Enqueued,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: 0,
            updated_at: 0,
            meta_json: "{not-json".to_string(),
        };
        let valid_liq_id = 920u128;
        let valid_receipt = make_swapping_receipt(valid_liq_id);
        let valid = make_row(valid_liq_id, valid_receipt);
        let valid_for_profit = valid.clone();
        let valid_id = valid.id.clone();
        let valid_id_for_success = valid_id.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![malformed, valid]));
        wal.expect_update_failure()
            .withf(move |id, status, error, bump| {
                id == malformed_id
                    && *status == ResultStatus::FailedPermanent
                    && error.contains("invalid meta_json")
                    && *bump
            })
            .times(1)
            .returning(|_, _, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == valid_id && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == valid_id_for_success && *status == ResultStatus::Succeeded && *bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_get_result()
            .times(1)
            .returning(move |_| Ok(Some(valid_for_profit.clone())));
        wal.expect_upsert_result().times(1).returning(|_| Ok(()));

        let calls = Arc::new(Mutex::new(0usize));
        let stage = test_stage(wal, NoopFinalizer { calls: calls.clone() });

        let outcomes = stage.process(&()).await.expect("valid row should still finalize");

        assert_eq!(outcomes.len(), 1);
        assert_eq!(*calls.lock().expect("calls lock"), 1);
    }

    #[tokio::test]
    async fn operator_required_result_is_parked_outside_the_runnable_queue() {
        let liq_id = 921u128;
        let row = make_row(liq_id, make_swapping_receipt(liq_id));
        let row_id = row.id.clone();
        let row_id_for_operator = row_id.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == row_id && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, bump| {
                id == row_id_for_operator && *status == ResultStatus::OperatorRequired && !*bump
            })
            .times(1)
            .returning(|_, _, _| Ok(()));

        let stage = test_stage(wal, OperatorRequiredFinalizer);

        let outcomes = stage.process(&()).await.expect("operator row should park cleanly");
        assert!(outcomes.is_empty());
    }

    /// With no venue, the simulator keeps the collateral. The settled row parks for an
    /// operator, and the finalizer never runs, so no swap or profit is reported.
    #[tokio::test]
    async fn a_retained_collateral_stage_parks_a_settled_row_without_a_swap() {
        let liq_id = 9_220u128;
        let row = make_row(liq_id, make_swapping_receipt(liq_id));
        let row_id = row.id.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_failure()
            .withf(move |id, status, error, _| {
                id == row_id
                    && *status == ResultStatus::OperatorRequired
                    && error == crate::simulator::RETAINED_COLLATERAL
            })
            .times(1)
            .returning(|_, _, _, _| Ok(()));

        let calls = Arc::new(Mutex::new(0usize));
        let stage = test_stage(wal, NoopFinalizer { calls: calls.clone() }).with_retained_collateral(true);

        let outcomes = stage.process(&()).await.expect("the settled row should park cleanly");
        assert!(outcomes.is_empty());
        assert_eq!(*calls.lock().expect("calls lock"), 0, "no swap may run");
    }

    /// A permanently failed row leaves the runnable queue for good. When the
    /// budget runs out on a row whose venue leg may still hold the funds, that
    /// would strand the custody with nothing tracking it, so the row must be
    /// parked for an operator instead -- and, because a parked row produces no
    /// finalized outcome, the park has to raise its own alert.
    #[tokio::test]
    async fn exhausted_retries_park_a_custody_holding_row_and_escalate_it() {
        let liq_id = 923u128;
        let mut row = make_row(liq_id, make_swapping_receipt(liq_id));
        row.error_count = MAX_FINALIZER_ERRORS - 1;
        let row_id = row.id.clone();
        let row_id_for_park = row_id.clone();
        let stored = row.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_result().returning(move |_| Ok(Some(stored.clone())));
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == row_id && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure()
            .withf(move |id, status, error, _| {
                id == row_id_for_park
                    && *status == ResultStatus::OperatorRequired
                    && error.contains("venue still holds the input")
            })
            .times(1)
            .returning(|_, _, _, _| Ok(()));

        let watchdog = Arc::new(RecordingWatchdog::default());
        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::VenueCustody("venue still holds the input".to_string()),
            },
        )
        .with_watchdog(watchdog.clone());

        let outcomes = stage.process(&()).await.expect("custody row should park cleanly");
        assert!(outcomes.is_empty());

        let alerts = watchdog.operator_alerts();
        assert_eq!(alerts.len(), 1, "a parked custody row must raise exactly one alert");
        let (execution_id, pending_step, details) = &alerts[0];
        assert_eq!(execution_id, &liq_id.to_string());
        assert_eq!(pending_step, "retry_budget_exhausted");
        assert!(details.contains("venue still holds the input"));
        assert!(details.contains("will not be retried automatically"));
    }

    #[tokio::test]
    async fn exhausted_custody_retries_escalate_when_the_park_write_fails() {
        let liq_id = 925u128;
        let mut row = make_row(liq_id, make_swapping_receipt(liq_id));
        row.error_count = MAX_FINALIZER_ERRORS - 1;
        let row_id = row.id.clone();
        let row_id_for_park = row_id.clone();
        let stored = row.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_result().returning(move |_| Ok(Some(stored.clone())));
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == row_id && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure()
            .withf(move |id, status, error, _| {
                id == row_id_for_park
                    && *status == ResultStatus::OperatorRequired
                    && error.contains("venue still holds the input")
            })
            .times(1)
            .returning(|_, _, _, _| Err(anyhow::anyhow!("WAL unavailable")));

        let watchdog = Arc::new(RecordingWatchdog::default());
        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::VenueCustody("venue still holds the input".to_string()),
            },
        )
        .with_watchdog(watchdog.clone());

        let outcomes = stage
            .process(&())
            .await
            .expect("failed park write should not suppress processing");
        assert!(outcomes.is_empty());

        let alerts = watchdog.operator_alerts();
        assert_eq!(alerts.len(), 1, "a failed park write must still alert an operator");
        let (execution_id, pending_step, details) = &alerts[0];
        assert_eq!(execution_id, &liq_id.to_string());
        assert_eq!(pending_step, "retry_budget_exhausted");
        assert!(details.contains("venue still holds the input"));
    }

    /// Below the limit the same error is an ordinary retry: parking early would
    /// bury a row that a transient venue outage would have resolved by itself,
    /// and alerting on it would train operators to ignore the alert.
    #[tokio::test]
    async fn custody_error_below_the_limit_stays_retryable_and_silent() {
        let liq_id = 924u128;
        let row = make_row(liq_id, make_swapping_receipt(liq_id));
        let row_id = row.id.clone();
        let row_id_for_retry = row_id.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == row_id && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure()
            .withf(move |id, status, _, bump| {
                id == row_id_for_retry && *status == ResultStatus::FailedRetryable && *bump
            })
            .times(1)
            .returning(|_, _, _, _| Ok(()));

        let watchdog = Arc::new(RecordingWatchdog::default());
        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::VenueCustody("venue still holds the input".to_string()),
            },
        )
        .with_watchdog(watchdog.clone());

        let outcomes = stage.process(&()).await.expect("custody row should retry");
        assert!(outcomes.is_empty());
        assert!(watchdog.operator_alerts().is_empty());
    }

    /// Slows repeated route failures and alerts before the two-hour deadline.
    #[tokio::test]
    async fn exhausted_route_search_retries_slowly_and_alerts_once() {
        let liq_id = 926u128;
        let mut row = make_row(liq_id, make_swapping_receipt(liq_id));
        row.error_count = MAX_FINALIZER_ERRORS - 1;
        let row_id = row.id.clone();
        let row_id_for_retry = row_id.clone();
        let stored = row.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_result().returning(move |_| Ok(Some(stored.clone())));
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == row_id && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_upsert_result()
            .withf(move |updated| {
                updated.id == row_id_for_retry
                    && updated.status == ResultStatus::FailedRetryable
                    && updated.error_count == MAX_FINALIZER_ERRORS
                    && updated.attempt == 0
                    && decode_receipt_wrapper(updated)
                        .unwrap()
                        .unwrap()
                        .no_route_since
                        .is_some()
            })
            .times(1)
            .returning(|_| Ok(()));

        let watchdog = Arc::new(RecordingWatchdog::default());
        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::NoRoute("no viable ICPSwap-first route: MEXC unavailable".to_string()),
            },
        )
        .with_watchdog(watchdog.clone());

        let outcomes = stage.process(&()).await.expect("route failure should retry");
        assert!(outcomes.is_empty(), "a row still retrying reports no outcome");

        let alerts = watchdog.operator_alerts();
        assert_eq!(alerts.len(), 1);
        let (execution_id, pending_step, details) = &alerts[0];
        assert_eq!(execution_id, &liq_id.to_string());
        assert_eq!(pending_step, "route_search_failed_5");
        assert!(details.contains("MEXC unavailable"));
    }

    #[tokio::test]
    async fn later_failures_restore_their_backoff_and_keep_the_recovery_preparation_budget() {
        use crate::persistance::{FinalizerRetryReason, sqlite::SqliteWalStore};

        let file = tempfile::NamedTempFile::new().unwrap();
        let wal = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let receipt = make_swapping_receipt(930);
        wal.upsert_result(make_row(930, receipt.clone())).await.unwrap();
        for (error, error_count, expected_reason, preparation_failures) in [
            (
                FinalizerError::NoRoute("venue unavailable".to_string()),
                0,
                Some(FinalizerRetryReason::NoRoute),
                1,
            ),
            (
                FinalizerError::NoRoute("venue unavailable".to_string()),
                MAX_FINALIZER_ERRORS,
                Some(FinalizerRetryReason::NoRoute),
                2,
            ),
            (
                FinalizerError::Retryable("plan write failed".to_string()),
                0,
                None,
                3,
            ),
        ] {
            let stage = FinalizeStage::new(
                wal.clone(),
                Arc::new(ErrorFinalizer { error }),
                Arc::new(SimpleProfitCalculator),
                Arc::new(MockPipelineAgent::new()),
                Principal::anonymous(),
                120,
                600,
            );
            let mut row = wal.get_result("930").await.unwrap().unwrap();
            row.error_count = error_count;
            wal.upsert_result(row.clone()).await.unwrap();
            stage
                .retry_preparation(&row, 930, &receipt, "WAL unavailable", Preparation::Recovery)
                .await
                .unwrap();
            row = wal.get_result("930").await.unwrap().unwrap();
            let wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
            assert_eq!(wrapper.last_retry_reason, Some(FinalizerRetryReason::RecoveryPreparation));
            row.updated_at = now_ts() - RECOVERY_PREPARATION_RETRY_SECS - 1;
            assert!(!stage.retry_not_due(&row, 930, Some(&wrapper)));
            wal.upsert_result(row).await.unwrap();

            assert!(stage.process(&()).await.unwrap().is_empty());
            let mut row = wal.get_result("930").await.unwrap().unwrap();
            let wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
            assert_eq!(wrapper.last_retry_reason, expected_reason);
            assert_eq!(wrapper.recovery_preparation_failures, preparation_failures);
            row.updated_at = now_ts() - 60;
            assert!(
                stage.retry_not_due(&row, 930, Some(&wrapper)),
                "route backoff exceeds 30 seconds"
            );
            let delay = if error_count == 0 { 120 } else { NO_ROUTE_SLOW_RETRY_SECS };
            row.updated_at = now_ts() - delay as i64 - 1;
            assert!(!stage.retry_not_due(&row, 930, Some(&wrapper)));
        }
    }

    #[tokio::test]
    async fn route_search_deadline_survives_restart_and_bypasses_backoff() {
        use crate::persistance::sqlite::SqliteWalStore;

        let file = tempfile::NamedTempFile::new().expect("database file");
        let path = file.path().to_str().unwrap();
        let wal = Arc::new(SqliteWalStore::new(path).expect("WAL"));
        let watchdog = Arc::new(RecordingWatchdog::default());
        wal.upsert_result(make_row(928, make_swapping_receipt(928)))
            .await
            .unwrap();
        let stage = FinalizeStage::new(
            wal.clone(),
            Arc::new(ErrorFinalizer {
                error: FinalizerError::NoRoute("no acceptable swap".to_string()),
            }),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            5,
            120,
        )
        .with_watchdog(watchdog.clone());
        let started_at = now_ts();
        assert!(stage.process(&()).await.unwrap().is_empty());
        assert_eq!(watchdog.operator_alerts().len(), 1);
        assert_eq!(watchdog.operator_alerts()[0].1, "route_search_failed_1");
        let row = wal.get_result("928").await.unwrap().unwrap();
        let since = decode_receipt_wrapper(&row).unwrap().unwrap().no_route_since.unwrap();
        assert!(
            since >= started_at,
            "old liquidation age does not consume the retry period"
        );
        assert_eq!((row.attempt, row.error_count), (0, 1));
        drop(stage);
        drop(wal);

        let wal = Arc::new(SqliteWalStore::new(path).expect("reopened WAL"));
        let stage = FinalizeStage::new(
            wal.clone(),
            Arc::new(ErrorFinalizer {
                error: FinalizerError::NoRoute("still unavailable".to_string()),
            }),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            0,
            0,
        )
        .with_watchdog(watchdog.clone());
        assert!(stage.process(&()).await.unwrap().is_empty());
        assert_eq!(
            watchdog.operator_alerts().len(),
            1,
            "a restart does not repeat the first-failure alert"
        );
        drop(stage);
        let mut row = wal.get_result("928").await.unwrap().unwrap();
        let mut wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
        assert_eq!(wrapper.no_route_since, Some(since));
        let before_deadline = now_ts() - 7_200 + 60;
        wrapper.no_route_since = Some(before_deadline);
        row.error_count = MAX_FINALIZER_ERRORS;
        encode_meta(&mut row, &wrapper).unwrap();
        wal.upsert_result(row).await.unwrap();
        wal_mark_no_route(wal.as_ref(), "928", "still no route".to_string())
            .await
            .unwrap();
        let row = wal.get_result("928").await.unwrap().unwrap();
        assert_eq!(
            decode_receipt_wrapper(&row).unwrap().unwrap().no_route_since,
            Some(before_deadline)
        );

        let calls = Arc::new(Mutex::new(0));
        let stage = FinalizeStage::new(
            wal.clone(),
            Arc::new(NoopFinalizer { calls: calls.clone() }),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            5,
            120,
        )
        .with_watchdog(watchdog.clone());
        assert!(stage.process(&()).await.unwrap().is_empty());
        assert_eq!(
            wal.get_result("928").await.unwrap().unwrap().status,
            ResultStatus::FailedRetryable
        );
        assert_eq!(watchdog.operator_alerts().len(), 1);

        let mut row = wal.get_result("928").await.unwrap().unwrap();
        let mut wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
        wrapper.no_route_since = Some(now_ts() - 7_200);
        encode_meta(&mut row, &wrapper).unwrap();
        wal.upsert_result(row).await.unwrap();
        assert_eq!(stage.process(&()).await.unwrap().len(), 1);
        let finished = wal.get_result("928").await.unwrap().unwrap();
        assert_eq!(finished.status, ResultStatus::Succeeded);
        assert_eq!(
            *calls.lock().unwrap(),
            1,
            "the finalizer can commit recovery at the deadline"
        );
        assert!(stage.process(&()).await.unwrap().is_empty());
        let alerts = watchdog.operator_alerts();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].1, "route_search_failed_1");

        let mut committed = make_row(929, make_swapping_receipt(929));
        let mut wrapper = decode_receipt_wrapper(&committed).unwrap().unwrap();
        wrapper.no_route_since = Some(now_ts() - 7_200);
        wrapper.venue_execution = Some(crate::persistance::VenueExecutionState {
            venue: "test".to_string(),
            state: serde_json::json!({}),
        });
        encode_meta(&mut committed, &wrapper).unwrap();
        wal.upsert_result(committed).await.unwrap();
        assert_eq!(stage.process(&()).await.unwrap().len(), 1);
        assert_eq!(*calls.lock().unwrap(), 2, "committed venue work can still finish");
        assert_eq!(watchdog.operator_alerts().len(), 1);
    }

    /// Past the budget a route failure waits the slow interval, not the normal cap.
    #[tokio::test]
    async fn slow_retry_row_waits_longer_than_the_normal_backoff() {
        let liq_id = 927u128;
        let mut row = make_row(liq_id, make_swapping_receipt(liq_id));
        row.status = ResultStatus::FailedRetryable;
        row.error_count = MAX_FINALIZER_ERRORS;
        row.updated_at = now_ts() - 600;

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));

        let calls = Arc::new(Mutex::new(0usize));
        let stage = test_stage(wal, NoopFinalizer { calls: calls.clone() });

        let outcomes = stage.process(&()).await.expect("waiting row is skipped");
        assert!(outcomes.is_empty());
        assert_eq!(
            *calls.lock().unwrap(),
            0,
            "ten minutes is inside the slow retry interval"
        );
    }

    /// Audit L18: an outcome is published only after its terminal status is
    /// durable. A failed write leaves the row to run again.
    /// Review finding 30: a later row's failed claim ended the batch, and the
    /// row finished before it lost its outcome for good.
    #[tokio::test]
    async fn a_later_row_that_fails_keeps_the_outcome_of_a_finished_row() {
        let finished = make_row(930u128, make_swapping_receipt(930u128));
        let blocked = make_row(931u128, make_swapping_receipt(931u128));
        let finished_for_profit = finished.clone();
        let (finished_id, blocked_id) = (finished.id.clone(), blocked.id.clone());
        let finished_id_for_success = finished_id.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .times(1)
            .return_once(move |_| Ok(vec![finished, blocked]));
        wal.expect_update_status()
            .withf(move |id, status, _| id == finished_id && *status == ResultStatus::InFlight)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, _| id == finished_id_for_success && *status == ResultStatus::Succeeded)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, _| id == blocked_id && *status == ResultStatus::InFlight)
            .times(1)
            .returning(|_, _, _| Err(anyhow::anyhow!("database locked")));
        wal.expect_get_result()
            .returning(move |_| Ok(Some(finished_for_profit.clone())));
        wal.expect_upsert_result().returning(|_| Ok(()));
        let stage = test_stage(
            wal,
            NoopFinalizer {
                calls: Arc::new(Mutex::new(0usize)),
            },
        );

        let outcomes = stage
            .process(&())
            .await
            .expect("one row's failure is not a batch error");

        assert_eq!(outcomes.len(), 1);
    }

    #[tokio::test]
    async fn failed_terminal_write_publishes_no_outcome() {
        let liq_id = 928u128;
        let row = make_row(liq_id, make_swapping_receipt(liq_id));
        let row_id = row.id.clone();
        let row_id_for_success = row_id.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .return_once(move |_| Ok(vec![row]));
        wal.expect_update_status()
            .withf(move |id, status, _| id == row_id && *status == ResultStatus::InFlight)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, _| id == row_id_for_success && *status == ResultStatus::Succeeded)
            .times(1)
            .returning(|_, _, _| Err(anyhow::anyhow!("database locked")));

        let stage = test_stage(
            wal,
            NoopFinalizer {
                calls: Arc::new(Mutex::new(0usize)),
            },
        );

        let outcomes = stage.process(&()).await.expect("a failed write is not a stage error");
        assert!(
            outcomes.is_empty(),
            "no export or notification before the status is durable"
        );
    }

    #[test]
    fn retry_delay_secs_progresses_exponentially() {
        assert_eq!(retry_delay_secs(5, 120, 1), 5);
        assert_eq!(retry_delay_secs(5, 120, 2), 10);
        assert_eq!(retry_delay_secs(5, 120, 3), 20);
        assert_eq!(retry_delay_secs(5, 120, 4), 40);
        assert_eq!(retry_delay_secs(5, 120, 5), 80);
    }

    #[test]
    fn retry_delay_secs_caps_at_max() {
        assert_eq!(retry_delay_secs(5, 120, 6), 120);
        assert_eq!(retry_delay_secs(5, 120, 7), 120);
        assert_eq!(retry_delay_secs(10, 10, 4), 10);
    }

    #[tokio::test]
    async fn finalize_marks_below_minimum_bridge_error_permanent_immediately() {
        let liq_id = 910u128;
        let receipt = make_swapping_receipt(liq_id);
        let row = make_row(liq_id, receipt.clone());
        let row_pending = row.clone();
        let row_for_profit = row.clone();
        let liq_id_str = liq_id.to_string();
        let liq_id_for_failure = liq_id_str.clone();

        let err = "ckETH@ICP -> ETH amount below minimum withdrawal (amount=0.0049 minimum=0.005)".to_string();
        let err_for_failure = err.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_pending.clone()]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == liq_id_str.as_str() && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure()
            .withf(move |id, status, last_error, bump| {
                id == liq_id_for_failure.as_str()
                    && *status == ResultStatus::FailedPermanent
                    && last_error == &err_for_failure
                    && *bump
            })
            .times(1)
            .returning(|_, _, _, _| Ok(()));
        wal.expect_get_result()
            .withf(move |id| id == liq_id.to_string().as_str())
            .times(1)
            .returning(move |_| Ok(Some(row_for_profit.clone())));
        wal.expect_upsert_result().times(1).returning(|_| Ok(()));

        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::BadDebtAmountFloor(err),
            },
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0].status, ExecutionStatus::SwapFailed(_)));
    }

    #[tokio::test]
    async fn finalize_accepts_below_minimum_bridge_error_for_bad_debt() {
        let liq_id = 912u128;
        let mut receipt = make_swapping_receipt(liq_id);
        receipt.request.liquidation.buy_bad_debt = true;
        let row = make_row(liq_id, receipt.clone());
        let row_pending = row.clone();
        let row_for_profit = row.clone();
        let liq_id_str = liq_id.to_string();
        let liq_id_for_success = liq_id_str.clone();

        let err = "ckETH@ICP -> ETH amount below minimum withdrawal (amount=0.0049 minimum=0.005)".to_string();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_pending.clone()]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == liq_id_str.as_str() && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, bump| {
                id == liq_id_for_success.as_str() && *status == ResultStatus::Succeeded && *bump
            })
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure().times(0);
        wal.expect_get_result()
            .withf(move |id| id == liq_id.to_string().as_str())
            .times(1)
            .returning(move |_| Ok(Some(row_for_profit.clone())));
        wal.expect_upsert_result().times(1).returning(|_| Ok(()));

        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::BadDebtAmountFloor(err.clone()),
            },
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert_eq!(outcomes.len(), 1);
        assert!(matches!(outcomes[0].status, ExecutionStatus::Success));
        assert!(outcomes[0].finalizer_result.finalized);
        assert!(
            outcomes[0]
                .finalizer_result
                .reason
                .as_deref()
                .is_some_and(|reason| reason.contains("bad debt finalizer amount floor accepted"))
        );
    }

    #[tokio::test]
    async fn finalize_keeps_ordinary_finalizer_error_retryable() {
        let liq_id = 911u128;
        let receipt = make_swapping_receipt(liq_id);
        let row = make_row(liq_id, receipt);
        let row_pending = row.clone();
        let liq_id_str = liq_id.to_string();
        let liq_id_for_failure = liq_id_str.clone();
        let err = "temporary bridge transport failure".to_string();
        let err_for_failure = err.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_pending.clone()]));
        wal.expect_update_status()
            .withf(move |id, status, bump| id == liq_id_str.as_str() && *status == ResultStatus::InFlight && !*bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure()
            .withf(move |id, status, last_error, bump| {
                id == liq_id_for_failure.as_str()
                    && *status == ResultStatus::FailedRetryable
                    && last_error == &err_for_failure
                    && *bump
            })
            .times(1)
            .returning(|_, _, _, _| Ok(()));
        wal.expect_get_result().times(0);
        wal.expect_upsert_result().times(0);

        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::Retryable(err),
            },
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert!(outcomes.is_empty());
    }

    #[tokio::test]
    async fn finalize_refreshes_pending_collateral_and_skips_if_still_pending() {
        let liq_id = 42u128;
        let initial_liq = make_liq_result(liq_id, TransferStatus::Pending, 0);
        let receipt = ExecutionReceipt {
            request: make_request(),
            liquidation_result: Some(initial_liq.clone()),
            status: ExecutionStatus::CollateralTransferFailed("collateral pending".to_string()),
            change_received: true,
        };
        let row = make_row(liq_id, receipt.clone());
        let row_pending = row.clone();
        let row_for_get = row.clone();
        let liq_id_str = liq_id.to_string();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_pending.clone()]));
        wal.expect_get_result()
            .withf(move |id| id == liq_id_str.as_str())
            .times(1)
            .returning(move |_| Ok(Some(row_for_get.clone())));

        wal.expect_upsert_result().times(1).returning(|_| Ok(()));
        wal.expect_update_status().times(0);

        let mut fresh_liq = initial_liq;
        fresh_liq.collateral_tx.tx_id = Some("pending-42".into());
        let args = Encode!(&liq_id).expect("encode should succeed");

        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh_liq.clone())));

        let finalizer = NoopFinalizer {
            calls: Arc::new(Mutex::new(0)),
        };

        let stage = FinalizeStage::new(
            Arc::new(wal),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(agent),
            Principal::anonymous(),
            5,
            120,
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert!(outcomes.is_empty(), "no outcomes while collateral pending");
    }

    #[tokio::test]
    async fn finalize_proceeds_after_collateral_success_refresh() {
        let liq_id = 77u128;
        let initial_liq = make_liq_result(liq_id, TransferStatus::Pending, 0);
        let receipt = ExecutionReceipt {
            request: make_request(),
            liquidation_result: Some(initial_liq.clone()),
            status: ExecutionStatus::CollateralTransferFailed("collateral pending".to_string()),
            change_received: true,
        };
        let row = make_row(liq_id, receipt.clone());
        let row_pending = row.clone();
        let row_for_get = row.clone();
        let liq_id_str = liq_id.to_string();
        let liq_id_str_status = liq_id_str.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_pending.clone()]));
        wal.expect_get_result()
            .withf(move |id| id == liq_id_str.as_str())
            .times(2)
            .returning(move |_| Ok(Some(row_for_get.clone())));

        wal.expect_upsert_result().times(2).returning(|_| Ok(()));
        wal.expect_update_status()
            .withf(move |id, status, bump| {
                id == liq_id_str_status.as_str() && *status == ResultStatus::Succeeded && *bump
            })
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut fresh_liq = initial_liq;
        fresh_liq.collateral_tx.status = TransferStatus::Success;
        let args = Encode!(&liq_id).expect("encode should succeed");

        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh_liq.clone())));

        let finalizer = NoopFinalizer {
            calls: Arc::new(Mutex::new(0)),
        };

        let stage = FinalizeStage::new(
            Arc::new(wal),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(agent),
            Principal::anonymous(),
            5,
            120,
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert_eq!(outcomes.len(), 1, "should finalize after collateral success");
        assert!(matches!(outcomes[0].status, ExecutionStatus::Success));
    }

    /// A liquidation that seized nothing finishes without a swap, also when the strategy planned one.
    /// A share request has no collateral transfer to wait for, and a token request has a transfer that succeeded.
    #[tokio::test]
    async fn finalize_finishes_a_row_that_seized_nothing_without_a_swap() {
        let payout_modes = [
            (Some(Principal::management_canister()), TransferStatus::Pending),
            (None, TransferStatus::Success),
        ];
        for (share_receiver, collateral_tx) in payout_modes {
            let liq_id = 78u128;
            let mut receipt = make_swapping_receipt(liq_id);
            receipt.request.liquidation.collateral_share_receiver = share_receiver;
            let mut liq = make_liq_result(liq_id, collateral_tx, 0);
            liq.amounts.collateral_received = Nat::from(0u8);
            liq.amounts.collateral_received_as_shares_native = None;
            liq.collateral_share_receiver = None;
            receipt.liquidation_result = Some(liq);
            let row = make_row(liq_id, receipt);
            let row_pending = row.clone();
            let liq_id_str = liq_id.to_string();

            let mut wal = MockWalStore::new();
            wal.expect_get_pending()
                .with(eq(100usize))
                .times(1)
                .returning(move |_| Ok(vec![row_pending.clone()]));
            wal.expect_get_result().returning(move |_| Ok(Some(row.clone())));
            wal.expect_upsert_result().returning(|_| Ok(()));
            wal.expect_update_status()
                .withf(move |id, status, _| id == liq_id_str.as_str() && *status == ResultStatus::Succeeded)
                .times(1)
                .returning(|_, _, _| Ok(()));

            // The agent has no expectation: a refresh of the liquidation would fail the test.
            let calls = Arc::new(Mutex::new(0));
            let stage = test_stage(wal, NoopFinalizer { calls: calls.clone() });

            let outcomes = stage.process(&()).await.expect("process should succeed");
            assert_eq!(outcomes.len(), 1, "the row finishes, share receiver {share_receiver:?}");
            assert_eq!(
                *calls.lock().unwrap(),
                0,
                "no swap runs, share receiver {share_receiver:?}"
            );
        }
    }

    /// A row whose collateral settled at once never passes the settlement
    /// watcher, so only finalize can see its change land.
    #[tokio::test]
    async fn finalize_re_reads_a_row_whose_change_was_still_pending_and_corrects_the_flag() {
        let liq_id = 78u128;
        let mut initial_liq = make_liq_result(liq_id, TransferStatus::Success, 0);
        initial_liq.change_tx.status = TransferStatus::Pending;
        let receipt = ExecutionReceipt {
            request: make_request(),
            liquidation_result: Some(initial_liq),
            status: ExecutionStatus::Success,
            change_received: false,
        };
        let row = make_row(liq_id, receipt.clone());
        let row_pending = row.clone();
        let row_for_get = row.clone();
        let liq_id_str = liq_id.to_string();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_pending.clone()]));
        wal.expect_get_result()
            .withf(move |id| id == liq_id_str.as_str())
            .returning(move |_| Ok(Some(row_for_get.clone())));
        // The corrected receipt is written back before the row is finalized.
        wal.expect_upsert_result()
            .withf(|row| {
                let wrapper = decode_receipt_wrapper(row)
                    .expect("stored meta decodes")
                    .expect("stored meta is present");
                wrapper.receipt.change_received
            })
            .times(1)
            .returning(|_| Ok(()));
        wal.expect_upsert_result().returning(|_| Ok(()));
        wal.expect_update_status().returning(|_, _, _| Ok(()));

        let fresh_liq = make_liq_result(liq_id, TransferStatus::Success, 0);
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(
                eq(Principal::anonymous()),
                eq("get_liquidation"),
                eq(Encode!(&liq_id).expect("encode should succeed")),
            )
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh_liq.clone())));

        let stage = FinalizeStage::new(
            Arc::new(wal),
            Arc::new(NoopFinalizer {
                calls: Arc::new(Mutex::new(0)),
            }),
            Arc::new(SimpleProfitCalculator),
            Arc::new(agent),
            Principal::anonymous(),
            5,
            120,
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].execution_receipt.change_received);
    }

    /// One finalize cycle over `row`; returns how often the finalizer ran.
    async fn finalize_calls_for(row: LiqResultRecord, mut wal: MockWalStore) -> usize {
        wal.expect_get_pending().returning(move |_| Ok(vec![row.clone()]));
        let calls = Arc::new(Mutex::new(0usize));
        let stage = test_stage(wal, NoopFinalizer { calls: calls.clone() });
        stage.process(&()).await.expect("process should succeed");
        *calls.lock().expect("calls lock")
    }

    /// Liquidation 1630 failed slowly for minutes: each release cleared its
    /// strikes, so only the lifetime attempt budget can stop such a row.
    #[tokio::test]
    async fn finalize_parks_a_row_that_exhausts_its_lifetime_attempt_budget() {
        let mut row = make_row(91, make_swapping_receipt(91));
        row.status = ResultStatus::Enqueued;
        row.attempt = MAX_FINALIZER_ATTEMPTS;

        let mut wal = MockWalStore::new();
        wal.expect_update_failure()
            .withf(|_, next, _, _| *next == ResultStatus::OperatorRequired)
            .times(1)
            .returning(|_, _, _, _| Ok(()));
        wal.expect_update_status().times(0);
        wal.expect_upsert_result().times(0);

        assert_eq!(
            finalize_calls_for(row, wal).await,
            0,
            "an exhausted row is not worked again"
        );
    }

    /// The cap counts work, not waiting, so a patient healthy row keeps running.
    #[tokio::test]
    async fn finalize_does_not_park_a_long_running_row_that_has_not_failed() {
        let mut row = make_row(92, make_swapping_receipt(92));
        row.status = ResultStatus::Enqueued;
        row.attempt = 1;

        let mut wal = MockWalStore::new();
        wal.expect_update_failure()
            .withf(|_, next, _, _| *next == ResultStatus::OperatorRequired)
            .times(0);
        wal.expect_update_status().returning(|_, _, _| Ok(()));
        wal.expect_upsert_result().returning(|_| Ok(()));
        wal.expect_get_result().returning(|_| Ok(None));

        assert_eq!(finalize_calls_for(row, wal).await, 1);
    }

    /// A route search that finds nothing did no work, so it is a strike but not
    /// an attempt. Otherwise a row on the slow retry (audit L17) would be parked
    /// by the attempt cap as soon as a route appears.
    #[tokio::test]
    async fn a_no_route_failure_is_a_strike_but_not_an_attempt() {
        let mut row = make_row(93, make_swapping_receipt(93));
        row.status = ResultStatus::Enqueued;
        let stored = row.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_result().returning(move |_| Ok(Some(stored.clone())));
        wal.expect_get_pending().returning(move |_| Ok(vec![row.clone()]));
        wal.expect_update_status().returning(|_, _, _| Ok(()));
        wal.expect_upsert_result()
            .withf(|updated| {
                updated.status == ResultStatus::FailedRetryable && updated.attempt == 0 && updated.error_count == 1
            })
            .times(1)
            .returning(|_| Ok(()));
        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::NoRoute("no acceptable swap".to_string()),
            },
        );

        assert!(stage.process(&()).await.expect("process should succeed").is_empty());
    }

    /// Given: A retryable row is not yet due under exponential backoff.
    /// When: Finalize stage processes pending rows.
    /// Then: The row is skipped and finalizer is not invoked.
    #[tokio::test]
    async fn finalize_skips_retryable_rows_until_backoff_window_expires() {
        // given
        const LIQUIDATION_ID: u128 = 88;
        const RECORDED_ERROR_COUNT: i32 = 3;
        const RETRY_BASE_DELAY_SECS: u64 = 5;
        const RETRY_MAX_DELAY_SECS: u64 = 120;
        const WAL_BATCH_LIMIT: usize = 100;

        let liq_id = LIQUIDATION_ID;
        let mut row = make_row(liq_id, make_swapping_receipt(liq_id));
        row.status = ResultStatus::FailedRetryable;
        row.error_count = RECORDED_ERROR_COUNT;
        row.updated_at = now_ts();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(WAL_BATCH_LIMIT))
            .times(1)
            .returning(move |_| Ok(vec![row.clone()]));
        wal.expect_update_status().times(0);
        wal.expect_get_result().times(0);
        wal.expect_upsert_result().times(0);

        let finalize_calls = Arc::new(Mutex::new(0usize));
        let finalizer = NoopFinalizer {
            calls: finalize_calls.clone(),
        };

        let stage = FinalizeStage::new(
            Arc::new(wal),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            RETRY_BASE_DELAY_SECS,
            RETRY_MAX_DELAY_SECS,
        );

        // when
        let outcomes = stage.process(&()).await.expect("process should succeed");

        // then
        assert!(outcomes.is_empty(), "backoff-gated rows should not finalize");
        assert_eq!(*finalize_calls.lock().expect("calls lock"), 0);
    }

    /// Given: A retryable row is already due under exponential backoff.
    /// When: Finalize stage processes pending rows.
    /// Then: The row is moved in-flight and finalized successfully.
    #[tokio::test]
    async fn finalize_processes_retryable_rows_after_backoff_window_expires() {
        // given
        const LIQUIDATION_ID: u128 = 89;
        const RECORDED_ERROR_COUNT: i32 = 3;
        const RETRY_BASE_DELAY_SECS: u64 = 5;
        const RETRY_MAX_DELAY_SECS: u64 = 120;
        const WAL_BATCH_LIMIT: usize = 100;
        const ALREADY_ELAPSED_WINDOW_SECS: i64 = 1_000;
        const EXPECTED_FINALIZE_CALLS: usize = 1;
        const EXPECTED_OUTCOME_COUNT: usize = 1;

        let liq_id = LIQUIDATION_ID;
        let mut row = make_row(liq_id, make_swapping_receipt(liq_id));
        row.status = ResultStatus::FailedRetryable;
        row.error_count = RECORDED_ERROR_COUNT;
        row.updated_at = now_ts().saturating_sub(ALREADY_ELAPSED_WINDOW_SECS);

        let row_for_pending = row.clone();
        let row_for_get = row.clone();
        let row_id = row.id.clone();
        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(WAL_BATCH_LIMIT))
            .times(1)
            .returning(move |_| Ok(vec![row_for_pending.clone()]));
        wal.expect_update_status()
            .withf(move |id, status, _| id == row_id && *status == ResultStatus::InFlight)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_status()
            .withf(|_, status, _| *status == ResultStatus::Succeeded)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_get_result()
            .times(1)
            .returning(move |_| Ok(Some(row_for_get.clone())));
        wal.expect_upsert_result().times(1).returning(|_| Ok(()));

        let finalize_calls = Arc::new(Mutex::new(0usize));
        let finalizer = NoopFinalizer {
            calls: finalize_calls.clone(),
        };

        let stage = FinalizeStage::new(
            Arc::new(wal),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            RETRY_BASE_DELAY_SECS,
            RETRY_MAX_DELAY_SECS,
        );

        // when
        let outcomes = stage.process(&()).await.expect("process should succeed");

        // then
        assert_eq!(
            outcomes.len(),
            EXPECTED_OUTCOME_COUNT,
            "backoff-expired row should finalize"
        );
        assert_eq!(*finalize_calls.lock().expect("calls lock"), EXPECTED_FINALIZE_CALLS);
    }

    #[tokio::test]
    async fn update_receipt_meta_preserves_wrapper_extensions() {
        let liq_id = 901u128;
        let old_receipt = ExecutionReceipt {
            request: make_request(),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Pending, 0)),
            status: ExecutionStatus::CollateralTransferFailed("pending".to_string()),
            change_received: true,
        };
        let new_receipt = ExecutionReceipt {
            request: make_request(),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Pending, 1)),
            status: ExecutionStatus::CollateralTransferFailed("pending".to_string()),
            change_received: true,
        };

        let mut row = LiqResultRecord {
            id: liq_id.to_string(),
            status: ResultStatus::Enqueued,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: 0,
            updated_at: 0,
            meta_json: "{}".to_string(),
        };
        let wrapper = LiqMetaWrapper {
            receipt: old_receipt,
            meta: vec![1, 2, 3],
            finalizer_decision: Some(FinalizerDecisionSnapshot {
                mode: "hybrid".to_string(),
                chosen: "dex".to_string(),
                reason: "test".to_string(),
                min_required_bps: 10.0,
                dex_preview_gross_bps: Some(12.0),
                dex_preview_net_bps: Some(11.5),
                cex_preview_gross_bps: None,
                cex_preview_net_bps: None,
                ts: 1,
                multi_venue_allocation: None,
            }),
            profit_snapshot: Some(WalProfitSnapshot {
                expected_profit_raw: "10".to_string(),
                realized_profit_raw: Some("9".to_string()),
                estimated_profit_raw: None,
                debt_symbol: "ckBTC".to_string(),
                debt_decimals: 8,
                updated_at: 1,
            }),
            venue_execution: None,
            meta_v2: None,
            share_holding: None,
            shortfall_since: None,
            no_route_since: None,
            recovery_preparation_failures: 0,
            last_retry_reason: None,
        };
        encode_meta(&mut row, &wrapper).expect("encode wrapper");

        let row_for_get = row.clone();
        let mut wal = MockWalStore::new();
        wal.expect_get_result()
            .withf(move |id| id == liq_id.to_string())
            .times(1)
            .returning(move |_| Ok(Some(row_for_get.clone())));
        wal.expect_upsert_result().times(1).returning(|row| {
            let wrapper = decode_receipt_wrapper(&row)
                .expect("decode wrapper")
                .expect("wrapper exists");
            assert_eq!(wrapper.meta, vec![1, 2, 3]);
            assert!(wrapper.finalizer_decision.is_some());
            assert!(wrapper.profit_snapshot.is_some());
            Ok(())
        });

        let stage = test_stage(
            wal,
            NoopFinalizer {
                calls: Arc::new(Mutex::new(0)),
            },
        );

        stage
            .update_receipt_meta(&liq_id.to_string(), &new_receipt)
            .await
            .expect("receipt meta update should succeed");
    }

    #[tokio::test]
    async fn finalize_persists_profit_snapshot_in_wal_meta() {
        let liq_id = 902u128;
        let receipt = ExecutionReceipt {
            request: make_request(),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success, 0)),
            status: ExecutionStatus::Success,
            change_received: true,
        };
        let row = make_row(liq_id, receipt.clone());
        let row_for_pending = row.clone();
        let row_for_get = row.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_for_pending.clone()]));
        wal.expect_update_status()
            .withf(|_, status, bump| *status == ResultStatus::Succeeded && *bump)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_get_result()
            .times(1)
            .returning(move |_| Ok(Some(row_for_get.clone())));
        wal.expect_upsert_result().times(1).returning(|row| {
            let wrapper = decode_receipt_wrapper(&row)
                .expect("decode wrapper")
                .expect("wrapper exists");
            let snapshot = wrapper.profit_snapshot.expect("profit snapshot should be present");
            assert_eq!(snapshot.expected_profit_raw, "0");
            assert!(snapshot.realized_profit_raw.is_some());
            assert_eq!(snapshot.debt_symbol, "ckBTC");
            assert_eq!(snapshot.debt_decimals, 8);
            Ok(())
        });

        let stage = test_stage(
            wal,
            NoopFinalizer {
                calls: Arc::new(Mutex::new(0)),
            },
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert_eq!(outcomes.len(), 1);
    }

    /// A permanent failure reports `SwapFailed` to the export and the operator,
    /// but the committed receipt has to keep describing what actually happened
    /// on chain. Overwriting it would leave the row unable to replan, because
    /// planning requires a successful execution, so a requeue could never
    /// finalize a liquidation whose collateral the trader already holds.
    #[tokio::test]
    async fn permanent_failure_reports_swap_failed_without_rewriting_the_committed_receipt() {
        let liq_id = 914u128;
        let receipt = ExecutionReceipt {
            request: make_swapping_receipt(liq_id).request,
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success, 0)),
            status: ExecutionStatus::Success,
            change_received: true,
        };
        let row = make_row(liq_id, receipt.clone());
        let row_for_pending = row.clone();
        let row_for_get = row.clone();

        let mut wal = MockWalStore::new();
        wal.expect_get_pending()
            .with(eq(100usize))
            .times(1)
            .returning(move |_| Ok(vec![row_for_pending.clone()]));
        wal.expect_update_status()
            .withf(|_, status, _| *status == ResultStatus::InFlight)
            .times(1)
            .returning(|_, _, _| Ok(()));
        wal.expect_update_failure()
            .withf(|_, status, _, _| *status == ResultStatus::FailedPermanent)
            .times(1)
            .returning(|_, _, _, _| Ok(()));
        wal.expect_get_result()
            .times(1)
            .returning(move |_| Ok(Some(row_for_get.clone())));
        wal.expect_upsert_result().times(1).returning(|row| {
            let wrapper = decode_receipt_wrapper(&row)
                .expect("decode wrapper")
                .expect("wrapper exists");
            assert!(
                matches!(wrapper.receipt.status, ExecutionStatus::Success),
                "the committed receipt must still be replannable, got {:?}",
                wrapper.receipt.status
            );
            assert!(wrapper.profit_snapshot.is_some(), "the PnL still has to be recorded");
            Ok(())
        });

        let stage = test_stage(
            wal,
            ErrorFinalizer {
                error: FinalizerError::Permanent("permanent multi-venue finalizer: no route".to_string()),
            },
        );

        let outcomes = stage.process(&()).await.expect("process should succeed");
        assert_eq!(outcomes.len(), 1);
        // The reported outcome still carries the failure for export and alerting.
        assert!(matches!(outcomes[0].status, ExecutionStatus::SwapFailed(_)));
    }
}
