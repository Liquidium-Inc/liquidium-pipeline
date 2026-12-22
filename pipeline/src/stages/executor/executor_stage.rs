use async_trait::async_trait;

use futures::{FutureExt, future::join_all};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, instrument};

use self::execution_error::ExecutionError;
use self::execution_support::{initial_change_received, wallet_change_settled};
use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::{
        collateral_payout_utils::{
            CollateralPayout, CollateralPayoutError, classify_collateral_payout, collateral_landed,
        },
        funding_policy::SelectedFunding,
        share_profile_adapter::ShareProfileError,
    },
    persistance::LiquidationIntentStore,
    stage::PipelineStage,
};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

use liquidium_pipeline_core::types::protocol_types::{LiquidationResult, LiquidationStatus, TransferStatus};

#[path = "execution_error.rs"]
mod execution_error;

#[path = "execution_support.rs"]
mod execution_support;

#[path = "supply_authorization.rs"]
mod supply_authorization;

#[path = "supply_submission.rs"]
mod supply_submission;

#[path = "wallet_submission.rs"]
mod wallet_submission;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ExecutionStatus {
    Pending,
    Success,
    LiquidationCallFailed(String),
    FailedLiquidation(String),
    ShareProfileSetupError(ShareProfileError),
    CollateralPayoutMismatch(CollateralPayoutError),
    CollateralTransferFailed(String),
    ChangeTransferFailed(String),
    SwapFailed(String),
}

impl ExecutionStatus {
    pub fn description(&self) -> String {
        match self {
            ExecutionStatus::Pending => "Pending".to_string(),
            ExecutionStatus::Success => "Success".to_string(),
            ExecutionStatus::LiquidationCallFailed(msg) => format!("LiquidationCallFailed: {}", msg),
            ExecutionStatus::ShareProfileSetupError(error) => {
                format!("Share profile setup error: {error}; verify profile setup and restart")
            }
            ExecutionStatus::CollateralPayoutMismatch(error) => format!("Collateral payout mismatch: {error}"),
            ExecutionStatus::FailedLiquidation(msg) => format!("FailedLiquidation: {}", msg),
            ExecutionStatus::CollateralTransferFailed(msg) => format!("CollateralTransferFailed: {}", msg),
            ExecutionStatus::ChangeTransferFailed(msg) => format!("ChangeTransferFailed: {}", msg),
            ExecutionStatus::SwapFailed(msg) => format!("SwapFailed: {}", msg),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionReceipt {
    pub request: ExecutorRequest,
    pub liquidation_result: Option<LiquidationResult>,
    pub status: ExecutionStatus,
    /// True when no wallet change is due or the last read showed it had settled.
    /// Used for display only.
    pub change_received: bool,
}

impl ExecutionReceipt {
    /// Returns the receipt of a liquidation that the canister answered.
    /// The normal call and the recovery of an interrupted call both use it, so their rows are the same.
    pub fn from_result(request: ExecutorRequest, liquidation: LiquidationResult) -> Self {
        let status = if let LiquidationStatus::FailedLiquidation(error) = &liquidation.status {
            ExecutionStatus::FailedLiquidation(error.clone())
        } else {
            match classify_collateral_payout(request.liquidation.collateral_share_receiver, &liquidation) {
                Ok(CollateralPayout::Shares(_) | CollateralPayout::NoCollateral) => ExecutionStatus::Success,
                Ok(CollateralPayout::Underlying) => match &liquidation.collateral_tx.status {
                    TransferStatus::Success => ExecutionStatus::Success,
                    TransferStatus::Pending => {
                        ExecutionStatus::CollateralTransferFailed("collateral pending".to_string())
                    }
                    TransferStatus::Failed(error) => ExecutionStatus::CollateralTransferFailed(error.clone()),
                },
                Err(error) => ExecutionStatus::CollateralPayoutMismatch(error),
            }
        };
        let change_received = initial_change_received(request.funding, &status, &liquidation.change_tx.status);
        Self {
            request,
            liquidation_result: Some(liquidation),
            status,
            change_received,
        }
    }

    /// Takes the pool's current view of the liquidation. A collateral transfer
    /// that has landed clears its earlier failure. Returns whether anything changed.
    pub fn apply_pool_view(&mut self, mut fresh: LiquidationResult) -> bool {
        // For a share payout, the pool reports the seized value, or 0 since pool commit 76723189.
        // The receipt keeps the amount that the withdraw paid.
        if let Some(current) = &self.liquidation_result
            && current.collateral_share_receiver.is_some()
        {
            fresh.amounts.collateral_received = current.amounts.collateral_received.clone();
        }
        let collateral_landed = collateral_landed(self.request.liquidation.collateral_share_receiver, &fresh);
        let change_received = wallet_change_settled(self.request.funding, &fresh.change_tx.status);
        let mut changed = false;
        if self.change_received != change_received {
            self.change_received = change_received;
            changed = true;
        }
        if self.liquidation_result.as_ref() != Some(&fresh) {
            self.liquidation_result = Some(fresh);
            changed = true;
        }
        if collateral_landed && matches!(self.status, ExecutionStatus::CollateralTransferFailed(_)) {
            self.status = ExecutionStatus::Success;
            changed = true;
        }
        changed
    }
}

#[async_trait]
impl<'a, A: PipelineAgent, D: LiquidationIntentStore> PipelineStage<'a, Vec<ExecutorRequest>, Vec<ExecutionReceipt>>
    for BasicExecutor<A, D>
{
    #[instrument(name = "executor.process", skip_all, err, fields(request_count = executor_requests.len()))]
    async fn process(&self, executor_requests: &'a Vec<ExecutorRequest>) -> Result<Vec<ExecutionReceipt>, String> {
        // Shares paid from wallet-funded liquidations use one shared profile recheck.
        let profile_recheck = self.recheck_unverified_profile(executor_requests).shared();
        debug!("Executing request {:?}", executor_requests);
        // Every request runs at the same time as the others.
        let futures = executor_requests
            .iter()
            .map(|request| self.execute_request(request.clone(), profile_recheck.clone()));
        let results = join_all(futures).await;

        // One failed request fails the batch, after every request has finished.
        let mut liquidations = Vec::with_capacity(results.len());
        for res in results {
            let receipt = res.map_err(|error| error.to_string())?;
            debug!("Receipt result {:?}", receipt);
            liquidations.push(receipt);
        }

        // The batch end reports change or refunds that the pool has not paid yet.
        for receipt in &liquidations {
            self.report_unpaid_change_or_refund(receipt).await;
        }

        Ok(liquidations)
    }
}

impl<A: PipelineAgent, D: LiquidationIntentStore> BasicExecutor<A, D> {
    /// Dispatches to the selected funding path.
    async fn execute_request(
        &self,
        request: ExecutorRequest,
        profile_recheck: impl Future<Output = ()>,
    ) -> Result<ExecutionReceipt, ExecutionError> {
        let summary = request.to_string();
        info!(funding = ?request.funding, "[executor] ⚡ liquidation req | {summary}");
        match request.funding {
            SelectedFunding::Wallet => {
                self.execute_wallet_liquidation(request, &summary, profile_recheck)
                    .await
            }
            SelectedFunding::Supply { .. } => self.execute_supply_liquidation(request).await,
        }
    }
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
