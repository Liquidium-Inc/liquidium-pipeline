//! Advances manual operations and automatic refills from the execution worker.
use super::{share_position_adapter::LendingSharePositions, supply_lock};
use crate::{
    context::PipelineContext,
    persistance::{WithdrawalNetwork, sqlite::SqliteWalStore},
};
use liquidium_pipeline_connectors::backend::ledger_history_backend::IndexLedgerHistory;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[path = "supply/commands.rs"]
mod commands;
#[path = "supply/deposit.rs"]
mod deposit;
#[path = "supply/deposit_credit.rs"]
mod deposit_credit;
pub(crate) use deposit_credit::first_event_at_or_after;
#[path = "supply/holding_recovery.rs"]
mod holding_recovery;
#[path = "supply/ingress.rs"]
mod ingress;
pub(crate) use ingress::WithdrawalAttempt;
#[path = "supply/prepare.rs"]
mod prepare;
#[path = "supply/refill.rs"]
mod refill;
pub use refill::resupply_destination;
#[path = "supply/state.rs"]
mod state;
#[path = "supply/withdraw.rs"]
mod withdraw;
#[path = "supply/withdrawal_group.rs"]
mod withdrawal_group;

#[cfg(test)]
pub(crate) use deposit::send_deposit_funding;
pub use state::{SupplyAction, SupplyCommand, SupplyError, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet};

const OPERATION_STEP_TIMEOUT: Duration = Duration::from_secs(30);
const TICK_BUDGET: Duration = Duration::from_secs(60);
const OPERATION_REVIEW_SECS: i64 = 3_600;
pub(crate) const CLOCK_MARGIN_SECS: i64 = 120;
/// Covers Lending's full acceptance window even when the signer uses a shorter lifetime.
pub(crate) const WITHDRAW_LOOKBACK_SECS: i64 = 300 + CLOCK_MARGIN_SECS;
const LEDGER_WINDOW_SECS: i64 = 86_400;

pub(crate) fn ledger_block(receipt: &str) -> Result<u64, SupplyError> {
    receipt
        .trim()
        .replace('_', "")
        .parse()
        .map_err(|_| SupplyError::Invalid("expected a ledger block index".into()))
}

pub struct SupplyOperations {
    ctx: Arc<PipelineContext>,
    wal: Arc<SqliteWalStore>,
    positions: LendingSharePositions<ic_agent::Agent>,
    history: Arc<IndexLedgerHistory<ic_agent::Agent>>,
    resupply_cursor: AtomicUsize,
    operation_cursor: AtomicUsize,
}

impl SupplyOperations {
    pub(crate) fn withdrawal_network(&self) -> WithdrawalNetwork {
        WithdrawalNetwork::from_config(&self.ctx.config)
    }

    pub(crate) async fn recover_payouts(&self, watchdog: &dyn crate::watchdog::Watchdog) -> anyhow::Result<()> {
        crate::stages::share_withdraw_watcher::payout_recovery::tick(
            self.wal.as_ref(),
            self.ctx.agent.as_ref(),
            &self.withdrawal_network(),
            watchdog,
            crate::utils::now_ts(),
        )
        .await
    }

    pub fn new(ctx: Arc<PipelineContext>, wal: Arc<SqliteWalStore>) -> Arc<Self> {
        let history = Arc::new(IndexLedgerHistory::new(ctx.agent.clone()));
        let positions = LendingSharePositions::new(
            ctx.agent.clone(),
            ctx.config.lending_canister,
            ctx.config.liquidator_principal,
        );
        Arc::new(Self {
            ctx,
            wal,
            positions,
            history,
            resupply_cursor: AtomicUsize::new(0),
            operation_cursor: AtomicUsize::new(0),
        })
    }

    pub(crate) fn history(&self, tracked_ids: &[String]) -> Result<Vec<SupplyOperation>, SupplyError> {
        self.wal
            .supply_history(tracked_ids)
            .map_err(|error| SupplyError::Storage(error.to_string()))
    }

    /// Runs a command under the standalone database lease and steps a recheck once.
    pub async fn command_locally(&self, command: SupplyCommand) -> Result<SupplyOperation, SupplyError> {
        let recheck = matches!(command, SupplyCommand::Recheck { .. });
        let operation = self.command(command).await?;
        if recheck && operation.can_advance() {
            let id = operation.request.id.clone();
            self.step(operation, OPERATION_STEP_TIMEOUT)
                .await
                .map_err(|error| SupplyError::Storage(error.to_string()))?;
            return self.command(SupplyCommand::Status { id }).await;
        }
        Ok(operation)
    }

    /// Advances pending operations within one execution-worker cycle.
    pub async fn tick(&self) -> anyhow::Result<()> {
        let started = Instant::now();
        let (wallets, refills, pending) = tokio::join!(
            crate::outbound::main_wallet::recover(&self.ctx, &self.wal),
            self.refill_balances(),
            self.step_pending(started),
        );
        if let Err(error) = wallets {
            tracing::warn!(%error, "Wallet withdrawal recovery failed");
        }
        if let Err(error) = refills {
            tracing::warn!(%error, "Resupply balance scan failed");
        }
        pending
    }

    /// Rotates the starting operation so repeated timeouts cannot starve the rest of the journal.
    async fn step_pending(&self, started: Instant) -> anyhow::Result<()> {
        use futures::{stream, StreamExt};
        let mut operations = self.wal.active_supply_operations()?;
        operations.retain(|op| op.can_advance());
        if operations.is_empty() {
            return Ok(());
        }
        let start = self.operation_cursor.load(Ordering::Relaxed) % operations.len();
        operations.rotate_left(start);
        stream::iter(operations)
            .for_each_concurrent(4, |saved| async move {
                let remaining = TICK_BUDGET.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return;
                }
                self.operation_cursor.fetch_add(1, Ordering::Relaxed);
                let id = saved.request.id.clone();
                if let Err(error) = self.step(saved, remaining.min(OPERATION_STEP_TIMEOUT)).await {
                    tracing::warn!(operation_id = %id, %error, "Supply operation step failed");
                }
            })
            .await;
        Ok(())
    }

    /// Advances and saves one operation while holding its pool lock.
    async fn step(&self, saved: SupplyOperation, budget: Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + budget;
        let Ok(_guard) = tokio::time::timeout_at(deadline, supply_lock::acquire(saved.request.pool)).await else {
            tracing::warn!(operation_id = %saved.request.id, "Timed out waiting for manual supply pool lock");
            return Ok(());
        };
        // Reloads under the lock before choosing a phase or moving funds.
        let Some(mut operation) = self.wal.supply_operation(&saved.request.id)? else {
            return Ok(());
        };
        if !operation.can_advance() {
            return Ok(());
        }
        let was_queued = matches!(operation.phase, SupplyPhase::Queued);
        if tokio::time::timeout_at(deadline, self.advance_operation(&mut operation))
            .await
            .is_err()
        {
            tracing::warn!(operation_id = %saved.request.id, "Manual supply step timed out");
            operation = reload_timed_out_operation(&self.wal, &saved.request.id)?;
        }
        if let Err(error) = self.wal.save_supply_operation(&operation) {
            use crate::accounting::wallet::WalletHold;

            match error.downcast_ref::<WalletHold>() {
                Some(WalletHold::TraderBusy(_)) if was_queued => {
                    operation.phase = SupplyPhase::Rejected {
                        reason: error.to_string(),
                    };
                    self.wal.save_supply_operation(&operation)?;
                }
                Some(_) => {
                    tracing::debug!(operation_id = %saved.request.id, %error, "Deferring supply funding");
                    return Ok(());
                }
                None => return Err(error),
            }
        }
        if operation.status() != saved.status() {
            tracing::info!(
                operation_id = %operation.request.id,
                pool = %operation.request.pool,
                status = operation.status(),
                "Supply operation changed status"
            );
        }
        Ok(())
    }

    fn matches_config(&self, operation: &SupplyOperation) -> bool {
        let config = &self.ctx.config;
        operation.matches_config(config.liquidator_principal, config.lending_canister, &config.ic_url)
    }

    /// Stops on configuration changes and parks unresolved failures after the review deadline.
    async fn advance_operation(&self, operation: &mut SupplyOperation) {
        if !self.matches_config(operation) {
            operation.park("identity or network changed; restore the original configuration before rechecking");
            return;
        }
        if operation.expire_unsent_refill() {
            return;
        }
        let Err(error) = self.advance_phase(operation).await else {
            return;
        };
        operation.note = Some(error);
        if operation.review_due() {
            operation.park("operation remains unresolved after one hour; inspect its receipts and recheck");
        }
    }

    /// Runs only the handler for the operation's saved phase.
    async fn advance_phase(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        match operation.effective_phase() {
            SupplyPhase::Queued => self.prepare(operation).await,
            SupplyPhase::Funding { .. } | SupplyPhase::Crediting { .. } => self.step_deposit(operation).await,
            SupplyPhase::Withdrawing { .. } => {
                self.step_withdrawal(operation).await
            }
            _ => Ok(()),
        }
    }
}

/// Reloads the durable phase after a timed-out call may have moved funds.
fn reload_timed_out_operation(wal: &SqliteWalStore, id: &str) -> anyhow::Result<SupplyOperation> {
    let mut operation = wal
        .supply_operation(id)?
        .ok_or_else(|| anyhow::anyhow!("supply operation is missing from the journal"))?;
    operation.note = Some("operation step timed out".into());
    if operation.review_due() {
        operation.park("operation timed out after the review deadline; inspect its receipts");
    }
    Ok(operation)
}

#[cfg(test)]
#[path = "supply/tests/mod.rs"]
mod tests;
