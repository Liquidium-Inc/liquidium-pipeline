use std::time::Duration;

use async_trait::async_trait;
use candid::{Encode, Principal};

use futures::{FutureExt, future::join_all};
use serde::{Deserialize, Serialize};
use tracing::instrument;
use tracing::{debug, info, warn};

use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::{
        collateral_payout_utils::{
            CollateralPayout, CollateralPayoutError, classify_collateral_payout, collateral_landed,
        },
        funding_policy::SelectedFunding,
        lending_queries::get_liquidation_inflow,
        share_profile_adapter::{ShareProfileError, liquidation_profile_error, verify_share_profile},
        supply_lock,
    },
    persistance::{LiquidationIntentConflict, LiquidationIntentStore},
    stage::PipelineStage,
    watchdog::WatchdogEvent,
};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

use liquidium_pipeline_core::types::protocol_types::{
    LiquidationResult, LiquidationStatus, ProtocolError, TransferStatus,
};

/// Limits how long share requests wait for a profile recheck before deferring to a later batch.
const SHARE_PROFILE_RECHECK_TIMEOUT: Duration = Duration::from_secs(10);
const SHARE_PROFILE_STOPPED_MESSAGE: &str =
    "not submitted: share liquidations stopped after a profile error; repair the profile setup and restart";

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

    /// Returns why a share request is not submitted now, or `None` when the request can go on.
    fn share_request_hold(&self, request: &ExecutorRequest) -> Option<String> {
        // A token request is never held.
        request.liquidation.collateral_share_receiver?;
        // A confirmed profile error stops share requests until the setup is repaired.
        if self.share_submissions_stopped() {
            return Some(SHARE_PROFILE_STOPPED_MESSAGE.to_string());
        }
        // A profile check without an answer makes share requests wait for the next check.
        if self.share_profile_unverified() {
            return Some("not submitted: the share profile could not be verified".to_string());
        }
        None
    }

    /// Returns the receipt of a held or rejected request with no repayment.
    fn no_repayment_receipt(request: ExecutorRequest, reason: String) -> ExecutionReceipt {
        ExecutionReceipt {
            request,
            liquidation_result: None,
            status: ExecutionStatus::FailedLiquidation(reason),
            change_received: true,
        }
    }

    /// Records a call that got no answer as ambiguous, and alerts an operator.
    async fn on_unanswered_call(
        &self,
        intent_id: &str,
        request: ExecutorRequest,
        error: String,
        summary: &str,
    ) -> Result<ExecutionReceipt, String> {
        warn!("Liquidation call failed {error}");
        // The lost reply held the liquidation id, so nothing can finalize the call.
        self.alert_unrecorded(
            intent_id,
            "liquidation-call-unanswered",
            format!(
                "liquidation call got no answer and may have run on chain: {error}; intent {intent_id} is ambiguous, and its collateral may be in the trader account with no WAL row | {summary}"
            ),
        )
        .await;
        self.intents
            .mark_ambiguous(intent_id, &error, None)
            .await
            .map_err(|store_error| format!("failed to mark liquidation intent {intent_id} ambiguous: {store_error}"))?;
        Ok(ExecutionReceipt {
            request,
            liquidation_result: None,
            status: ExecutionStatus::LiquidationCallFailed(error),
            change_received: true,
        })
    }

    /// Records a call that the canister refused. A profile refusal also stops share requests.
    async fn on_refused_call(
        &self,
        intent_id: &str,
        request: ExecutorRequest,
        refusal: ProtocolError,
        summary: &str,
    ) -> Result<ExecutionReceipt, String> {
        warn!("[executor] liquidate_with_slippage rejected by canister | {summary} | err={refusal:?}");
        let error = format!("{:?}", refusal);
        let share_receiver = request.liquidation.collateral_share_receiver;
        let mut receipt = Self::no_repayment_receipt(request, error.clone());
        // The typed refusal says whether the profile setup is the cause.
        if let Some(profile_error) = liquidation_profile_error(share_receiver, &refusal) {
            self.stop_for_profile_error(&mut receipt, profile_error, summary).await;
        }
        self.save_failed(intent_id, None, receipt, &error).await
    }

    /// Records the result of a call that ran: a failed liquidation, or an accepted one for the finalizer.
    async fn on_liquidation_result(
        &self,
        intent_id: &str,
        request: ExecutorRequest,
        liquidation: LiquidationResult,
        summary: &str,
    ) -> Result<ExecutionReceipt, String> {
        let liquidation_id = liquidation.id.to_string();
        let share_receiver = request.liquidation.collateral_share_receiver;
        // A missing change must not stop the receipt: the WAL is the only handoff to the finalizer (audit L04).
        let mut receipt = ExecutionReceipt::from_result(request, liquidation.clone());

        if let ExecutionStatus::FailedLiquidation(error) = &receipt.status {
            let error = error.clone();
            warn!(
                "[executor] liquidate_with_slippage returned FailedLiquidation | liq_id={} | {summary} | err={error}",
                liquidation_id
            );
            if let Some(expected) = share_receiver {
                self.recheck_profile_after_failure(&mut receipt, expected, summary)
                    .await;
            }
            return self.save_failed(intent_id, Some(liquidation_id), receipt, &error).await;
        }
        if matches!(receipt.status, ExecutionStatus::CollateralTransferFailed(_)) {
            info!(
                "[executor] 🧱 collateral_tx status={:?} liq_id={liquidation_id}",
                liquidation.collateral_tx.status
            );
        }

        debug!("Executed liquidation {:?}", liquidation);
        self.persist_accepted_receipt(intent_id, &liquidation_id, &receipt).await?;
        Ok(receipt)
    }

    /// Checks the profile after a liquidation failed post-repayment, because that failure carries only text.
    async fn recheck_profile_after_failure(&self, receipt: &mut ExecutionReceipt, expected: Principal, summary: &str) {
        let check = verify_share_profile(
            self.agent.as_ref(),
            &self.lending_canister,
            self.account_id.owner,
            expected,
        )
        .await;
        match check {
            Ok(()) => {}
            // A call without an answer proves nothing about the setup, so only share requests wait.
            Err(ShareProfileError::Call(error)) => self.mark_profile_unverified(&error, summary),
            // A confirmed profile error stops share requests.
            Err(error) => self.stop_for_profile_error(receipt, error, summary).await,
        }
    }

    /// A liquidation that may have run has no WAL row, so nothing finalizes it.
    /// The intent id keys the alert, so two liquidations never share a cooldown.
    async fn alert_unrecorded(&self, intent_id: &str, pending_step: &str, details: String) {
        self.watchdog
            .notify(WatchdogEvent::OperatorRequired {
                execution_id: intent_id.to_string(),
                venue: "protocol".to_string(),
                pending_step: pending_step.to_string(),
                owner: self.account_id.owner.to_text(),
                details,
            })
            .await;
    }

    /// True after a profile error stopped new share liquidations, until the bot restarts.
    fn share_submissions_stopped(&self) -> bool {
        self.share_profile_failed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// True after a profile check that got no answer, until a later check passes.
    fn share_profile_unverified(&self) -> bool {
        self.share_profile_unverified.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Makes share requests wait after a profile check that got no answer. Token requests go on.
    fn mark_profile_unverified(&self, error: &str, summary: &str) {
        self.share_profile_unverified
            .store(true, std::sync::atomic::Ordering::SeqCst);
        warn!("[executor] share profile check got no answer; share requests wait | {summary} | err={error}");
    }

    /// Checks the share profile again after a check that got no answer.
    /// A pass lets share requests go on, and a confirmed setup error stops share submissions until a restart.
    async fn recheck_unverified_profile(&self, requests: &[ExecutorRequest]) {
        if self.share_submissions_stopped() || !self.share_profile_unverified() {
            return;
        }
        // Only a share request names the profile to check. Without one, the batch has nothing that waits.
        let Some(expected) = requests
            .iter()
            .filter(|request| matches!(request.funding, SelectedFunding::Wallet))
            .find_map(|request| request.liquidation.collateral_share_receiver)
        else {
            return;
        };
        let check = tokio::time::timeout(
            SHARE_PROFILE_RECHECK_TIMEOUT,
            verify_share_profile(
                self.agent.as_ref(),
                &self.lending_canister,
                self.account_id.owner,
                expected,
            ),
        )
        .await;
        let check = match check {
            Ok(check) => check,
            Err(_) => {
                warn!("[executor] share profile recheck timed out; share requests wait for a later batch");
                return;
            }
        };
        match check {
            Ok(()) => {
                self.share_profile_unverified
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                info!("[executor] share profile verified again; share requests go on");
            }
            Err(ShareProfileError::Call(error)) => {
                warn!("[executor] share profile check still got no answer; share requests wait | err={error}");
            }
            Err(error) => {
                self.latch_profile_error(&error, "profile recheck").await;
            }
        }
    }

    /// Stops new share submissions and records the setup error while preserving the liquidation result.
    async fn stop_for_profile_error(&self, receipt: &mut ExecutionReceipt, error: ShareProfileError, summary: &str) {
        self.latch_profile_error(&error, summary).await;
        receipt.status = ExecutionStatus::ShareProfileSetupError(error);
    }

    /// Stops new share submissions until a restart and alerts an operator. Token submissions continue.
    async fn latch_profile_error(&self, error: &ShareProfileError, summary: &str) {
        self.share_profile_failed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        tracing::error!(%error, "Share profile setup invalid; share liquidations stopped until a restart | {summary}");
        self.watchdog
            .notify(WatchdogEvent::OperatorRequired {
                execution_id: "share-profile".to_string(),
                venue: "protocol".to_string(),
                pending_step: "share_profile_setup".to_string(),
                owner: self.account_id.owner.to_text(),
                details: format!(
                    "Share liquidations are stopped; token liquidations continue. \
                     Repair the share profile setup, then restart the bot: {error}"
                ),
            })
            .await;
    }

    /// Saves a rejected liquidation on its intent and returns its receipt.
    async fn save_failed(
        &self,
        intent_id: &str,
        liquidation_id: Option<String>,
        receipt: ExecutionReceipt,
        error: &str,
    ) -> Result<ExecutionReceipt, String> {
        self.intents
            .mark_failed(intent_id, liquidation_id, Some(receipt.clone()), error)
            .await
            .map_err(|store_error| format!("failed to mark liquidation intent {intent_id} failed: {store_error}"))?;
        Ok(receipt)
    }

    /// Logs a liquidation whose change or refund has not landed yet (audit L04).
    /// The pool retries a temporary failure for about nine hours, and only a
    /// pool admin can recover a payment that never lands, so the bot only reports it.
    async fn report_unpaid_change_or_refund(&self, liquidation: &LiquidationResult) {
        if matches!(liquidation.change_tx.status, TransferStatus::Success) {
            return;
        }
        // The pool keeps this record until it owes nothing. A failed deposit
        // that moved no money has none, so it needs no report.
        match get_liquidation_inflow(self.agent.as_ref(), &self.lending_canister, liquidation.id).await {
            Ok(None) => {}
            Ok(Some(inflow)) => tracing::error!(
                liquidation_id = %liquidation.id,
                debt_amount = %inflow.debt_amount,
                change_tx = ?liquidation.change_tx.status,
                "[executor] the pool has not returned the change or refund yet; it retries a temporary failure for about nine hours, and if the money never lands a pool admin must recover this liquidation"
            ),
            Err(error) => tracing::error!(
                liquidation_id = %liquidation.id,
                change_tx = ?liquidation.change_tx.status,
                "[executor] could not read what the pool still owes for this liquidation: {error}"
            ),
        }
    }

    /// Saves acceptance and queue handoff together, retaining the receipt for recovery if the write fails.
    async fn persist_accepted_receipt(
        &self,
        intent_id: &str,
        liquidation_id: &str,
        receipt: &ExecutionReceipt,
    ) -> Result<(), String> {
        // The chain has already moved funds. Retry only the atomic local write,
        // never the liquidation call. Keep retries bounded within the cycle timeout.
        let mut last_error = String::new();
        for attempt in 0..3 {
            match self.intents.mark_accepted(intent_id, liquidation_id, receipt).await {
                Ok(()) => return Ok(()),
                Err(error) => last_error = error.to_string(),
            }
            if attempt < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
        }

        let mut details = format!(
            "liquidation {liquidation_id} succeeded on-chain but intent {intent_id} could not be accepted: {last_error}; operator reconciliation required; do not resubmit"
        );
        // Preserve the successful receipt separately from the failed execution-row
        // insert. Ambiguous intents are never picked up for automatic resubmission.
        if let Err(error) = self.intents.mark_ambiguous(intent_id, &details, Some(receipt.clone())).await {
            details.push_str(&format!("; could not persist ambiguous state: {error}"));
        }
        tracing::error!(intent_id, liquidation_id, receipt = ?receipt, "{details}");
        self.alert_unrecorded(intent_id, "persist-liquidation-result", details.clone())
            .await;
        Err(details)
    }
}

fn request_summary(request: &ExecutorRequest) -> String {
    let liquidation = &request.liquidation;
    format!(
        "borrower={} | debt_pool={} | collateral_pool={} | debt={} | bad_debt={} | min_collateral_amount={} | collateral_payout={} | collateral_share_receiver={:?} | receiver_address={}",
        liquidation.borrower.to_text(),
        liquidation.debt_pool_id.to_text(),
        liquidation.collateral_pool_id.to_text(),
        liquidation.debt_amount,
        liquidation.buy_bad_debt,
        request.min_collateral_amount,
        if liquidation.collateral_share_receiver.is_some() {
            "shares"
        } else {
            "underlying"
        },
        liquidation.collateral_share_receiver,
        liquidation.receiver_address,
    )
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
