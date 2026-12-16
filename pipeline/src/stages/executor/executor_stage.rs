use async_trait::async_trait;
use candid::Encode;

use futures::{FutureExt, future::join_all};
use serde::{Deserialize, Serialize};
use tracing::instrument;
use tracing::{debug, info};

use self::execution_support::{SHARE_PROFILE_STOPPED_MESSAGE, request_summary};

use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::{
        collateral_payout_utils::{
            CollateralPayout, CollateralPayoutError, classify_collateral_payout, collateral_landed,
        },
        funding_policy::SelectedFunding,
        share_profile_adapter::ShareProfileError,
        supply_lock,
    },
    persistance::{LiquidationIntentConflict, LiquidationIntentStore},
    stage::PipelineStage,
};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

use liquidium_pipeline_core::types::protocol_types::{
    LiquidationResult, LiquidationStatus, ProtocolError, TransferStatus,
};

#[path = "execution_support.rs"]
mod execution_support;

#[path = "supply_authorization.rs"]
mod supply_authorization;

#[path = "supply_submission.rs"]
mod supply_submission;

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
        // A failed liquidation keeps the default, as before. No retry reads this flag.
        let change_received = matches!(request.funding, SelectedFunding::Supply { .. })
            || matches!(status, ExecutionStatus::FailedLiquidation(_))
            || matches!(liquidation.change_tx.status, TransferStatus::Success);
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
        let change_received = matches!(self.request.funding, SelectedFunding::Supply { .. })
            || matches!(fresh.change_tx.status, TransferStatus::Success);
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
            let receipt = res?;
            debug!("Receipt result {:?}", receipt);
            liquidations.push(receipt);
        }

        // The batch end reports change or refunds that the pool has not paid yet.
        for liquidation in liquidations
            .iter()
            .filter(|receipt| matches!(receipt.request.funding, SelectedFunding::Wallet))
            .filter_map(|receipt| receipt.liquidation_result.as_ref())
        {
            self.report_unpaid_change_or_refund(liquidation).await;
        }

        Ok(liquidations)
    }
}

impl<A: PipelineAgent, D: LiquidationIntentStore> BasicExecutor<A, D> {
    /// Locks the affected supply pools and dispatches to the selected funding path.
    async fn execute_request(
        &self,
        request: ExecutorRequest,
        profile_recheck: impl Future<Output = ()>,
    ) -> Result<ExecutionReceipt, String> {
        // Waits for the shared recheck if a wallet-funded share payout's profile was left unverified.
        // Supply-funded requests verify their linked profile during authorization.
        if matches!(request.funding, SelectedFunding::Wallet) && request.liquidation.collateral_share_receiver.is_some()
        {
            profile_recheck.await;
        }
        let mut pools = Vec::new();
        if matches!(request.funding, SelectedFunding::Supply { .. }) {
            pools.push(request.liquidation.debt_pool_id);
        }
        if request.liquidation.collateral_share_receiver.is_some() {
            pools.push(request.liquidation.collateral_pool_id);
        }
        // Acquires each pool lock once in principal order.
        pools.sort_unstable();
        pools.dedup();
        let mut supply_guards = Vec::with_capacity(pools.len());
        for pool in pools {
            let guard = supply_lock::acquire(pool).await;
            let manual_supply_busy = self
                .intents
                .manual_supply_busy(pool)
                .await
                .map_err(|error| error.to_string())?;
            if manual_supply_busy {
                return Ok(Self::no_repayment_receipt(
                    request,
                    format!("pool {pool} has a manual supply operation in progress"),
                ));
            }
            supply_guards.push(guard);
        }
        let summary = request_summary(&request);
        info!(funding = ?request.funding, "[executor] ⚡ liquidation req | {summary}");
        match request.funding {
            SelectedFunding::Wallet => self.execute_wallet_liquidation(request, &summary).await,
            SelectedFunding::Supply { .. } => self.execute_supply_liquidation(request).await,
        }
    }

    /// Saves the wallet intent, submits the wallet-funded update, and records the outcome.
    async fn execute_wallet_liquidation(
        &self,
        request: ExecutorRequest,
        summary: &str,
    ) -> Result<ExecutionReceipt, String> {
        let args = Encode!(&request.liquidation, &request.min_collateral_amount).map_err(|error| error.to_string())?;

        // Holds share payouts before journaling if the profile is unverified or share submissions have stopped.
        if let Some(reason) = self.share_request_hold(&request) {
            return Ok(Self::no_repayment_receipt(request, reason));
        }
        let intent_id = uuid::Uuid::new_v4().to_string();
        if let Err(source) = self.intents.create_submitting(&intent_id, &request).await {
            if let Some(conflict) = source.downcast_ref::<LiquidationIntentConflict>() {
                return Ok(Self::no_repayment_receipt(request, conflict.to_string()));
            }
            return Err(format!("failed to persist liquidation intent {intent_id}: {source}"));
        }
        // Closes the saved intent if another request stopped share submissions during the journal write.
        if request.liquidation.collateral_share_receiver.is_some() && self.share_submissions_stopped() {
            let receipt = Self::no_repayment_receipt(request, SHARE_PROFILE_STOPPED_MESSAGE.to_string());
            return self
                .save_failed(&intent_id, None, receipt, SHARE_PROFILE_STOPPED_MESSAGE)
                .await;
        }

        let reply = self
            .agent
            .call_update::<Result<LiquidationResult, ProtocolError>>(
                &self.lending_canister,
                "liquidate_with_slippage",
                args,
            )
            .await;
        match reply {
            // No answer: the call may have run on chain.
            Err(error) => self.on_unanswered_call(&intent_id, request, error, summary).await,
            // The canister refused the call before it moved funds.
            Ok(Err(refusal)) => self.on_refused_call(&intent_id, request, refusal, summary).await,
            // The canister ran the call and returned its result.
            Ok(Ok(liquidation)) => {
                self.on_liquidation_result(&intent_id, request, liquidation, summary)
                    .await
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
