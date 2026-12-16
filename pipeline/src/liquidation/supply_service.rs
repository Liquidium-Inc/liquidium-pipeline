//! Advances saved manual supply operations from the execution worker.
use super::{share_position_adapter::LendingSharePositions, supply_lock};
use crate::{context::PipelineContext, persistance::sqlite::SqliteWalStore};
use liquidium_pipeline_connectors::backend::ledger_history_backend::IndexLedgerHistory;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[path = "supply/commands.rs"]
mod commands;
#[path = "supply/deposit.rs"]
mod deposit;
#[path = "supply/prepare.rs"]
mod prepare;
#[path = "supply/state.rs"]
mod state;
#[path = "supply/withdraw.rs"]
mod withdraw;

pub use state::{SupplyAction, SupplyCommand, SupplyError, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet};

const OPERATION_STEP_TIMEOUT: Duration = Duration::from_secs(30);
const TICK_BUDGET: Duration = Duration::from_secs(60);
const OPERATION_REVIEW_SECS: i64 = 3_600;
const CLOCK_MARGIN_SECS: i64 = 120;
const LEDGER_WINDOW_SECS: i64 = 86_400;
const MAX_PAYOUT_FEES: u8 = 3;

pub struct SupplyOperations {
    ctx: Arc<PipelineContext>,
    wal: Arc<SqliteWalStore>,
    positions: LendingSharePositions<ic_agent::Agent>,
}

impl SupplyOperations {
    pub fn new(ctx: Arc<PipelineContext>, wal: Arc<SqliteWalStore>) -> Arc<Self> {
        let positions = LendingSharePositions::new(
            ctx.agent.clone(),
            Arc::new(IndexLedgerHistory::new(ctx.agent.clone())),
            ctx.config.lending_canister,
            ctx.config.liquidator_principal,
        );
        Arc::new(Self { ctx, wal, positions })
    }

    /// Advances pending operations within one execution-worker cycle.
    pub async fn tick(&self) -> anyhow::Result<()> {
        let started = Instant::now();
        for deposit in self.wal.queued_resupply()? {
            let pool = deposit.proceeds.pool;
            let Some(guard) = tokio::time::timeout(OPERATION_STEP_TIMEOUT, supply_lock::acquire(pool))
                .await
                .ok()
            else {
                break;
            };
            if started.elapsed() >= TICK_BUDGET {
                break;
            }
            if deposit.proceeds.owner == self.ctx.config.liquidator_principal
                && !self.wal.liquidation_supply_busy(pool, true)?
            {
                self.wal
                    .start_resupply(deposit, self.ctx.config.lending_canister, &self.ctx.config.ic_url)?;
            }
            drop(guard);
        }
        for saved in self.wal.active_supply_operations()? {
            if !saved.can_advance() {
                continue;
            }
            // Includes time spent waiting for the pool lock in this cycle's budget.
            let remaining = TICK_BUDGET.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                break;
            }
            let id = saved.request.id.clone();
            match tokio::time::timeout(remaining.min(OPERATION_STEP_TIMEOUT), self.step(saved)).await {
                Ok(result) => result?,
                Err(_) => {
                    tracing::warn!(operation_id = %id, "Manual supply step timed out; its saved intent remains pending")
                }
            }
        }
        Ok(())
    }

    /// Advances and saves one operation while holding its pool lock.
    async fn step(&self, saved: SupplyOperation) -> anyhow::Result<()> {
        let _guard = supply_lock::acquire(saved.request.pool).await;
        // Reloads under the lock before choosing a phase or moving funds.
        let Some(mut operation) = self.wal.supply_operation(&saved.request.id)? else {
            return Ok(());
        };
        if !operation.can_advance() {
            return Ok(());
        }
        self.advance_operation(&mut operation).await;
        // Persists the result before another manual or automatic operation can use this pool.
        self.wal.save_supply_operation(&operation)?;
        if operation.status() != saved.status() {
            tracing::info!(
                operation_id = %operation.request.id,
                pool = %operation.request.pool,
                status = operation.status(),
                "Manual supply operation changed status"
            );
        }
        Ok(())
    }

    /// Stops on configuration changes and parks unresolved failures after the review deadline.
    async fn advance_operation(&self, operation: &mut SupplyOperation) {
        if operation.owner != self.ctx.config.liquidator_principal
            || operation.lending_canister != self.ctx.config.lending_canister
            || operation.ic_url != self.ctx.config.ic_url
        {
            operation.park("identity or network changed; restore the original configuration before rechecking");
            return;
        }
        let Err(error) = self.advance_phase(operation).await else {
            return;
        };
        operation.note = Some(error);
        if operation.review_due() && !matches!(operation.phase, SupplyPhase::NeedsReview { .. }) {
            operation.park("operation remains unresolved after one hour; inspect its receipts and recheck");
        }
    }

    /// Runs only the handler for the operation's saved phase.
    async fn advance_phase(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        match operation.phase {
            SupplyPhase::Queued => self.prepare(operation).await,
            SupplyPhase::Funding { .. } | SupplyPhase::Crediting { .. } => self.step_deposit(operation).await,
            SupplyPhase::Withdrawing { .. } | SupplyPhase::AwaitingPayout { .. } => {
                self.step_withdrawal(operation).await
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
#[path = "supply/tests/mod.rs"]
mod tests;
