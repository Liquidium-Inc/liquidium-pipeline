use std::time::Duration;

use candid::Principal;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::{LiquidationResult, ProtocolError, TransferStatus};
use tracing::{debug, info, warn};

use super::{
    ExecutionReceipt, ExecutionStatus,
    execution_error::{AcceptedHandoffError, ExecutionError},
};
use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::{
        funding_policy::SelectedFunding,
        lending_queries::get_liquidation_inflow,
        share_profile_adapter::{ShareProfileError, liquidation_profile_error, verify_share_profile},
    },
    persistance::LiquidationIntentStore,
    watchdog::WatchdogEvent,
};

/// Limits how long share requests wait for a profile recheck before deferring to a later batch.
const SHARE_PROFILE_RECHECK_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const SHARE_PROFILE_STOPPED_MESSAGE: &str =
    "not submitted: share liquidations stopped after a profile error; repair the profile setup and restart";

impl<A: PipelineAgent, D: LiquidationIntentStore> BasicExecutor<A, D> {
    /// Returns why a share request is not submitted now, or `None` when the request can go on.
    pub(super) fn share_request_hold(&self, request: &ExecutorRequest) -> Option<String> {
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
    pub(super) fn no_repayment_receipt(request: ExecutorRequest, reason: String) -> ExecutionReceipt {
        ExecutionReceipt {
            request,
            liquidation_result: None,
            status: ExecutionStatus::FailedLiquidation(reason),
            change_received: true,
        }
    }

    /// Records a call that got no answer as ambiguous, and alerts an operator.
    pub(super) async fn on_unanswered_call(
        &self,
        intent_id: &str,
        request: ExecutorRequest,
        error: String,
        summary: &str,
    ) -> Result<ExecutionReceipt, ExecutionError> {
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
            .map_err(|source| ExecutionError::RecordWalletAmbiguity {
                intent_id: intent_id.to_owned(),
                source,
            })?;
        Ok(ExecutionReceipt {
            request,
            liquidation_result: None,
            status: ExecutionStatus::LiquidationCallFailed(error),
            change_received: true,
        })
    }

    /// Records a call that the canister refused. A profile refusal also stops share requests.
    pub(super) async fn on_refused_call(
        &self,
        intent_id: &str,
        request: ExecutorRequest,
        refusal: ProtocolError,
        summary: &str,
    ) -> Result<ExecutionReceipt, ExecutionError> {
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
    pub(super) async fn on_liquidation_result(
        &self,
        intent_id: &str,
        request: ExecutorRequest,
        liquidation: LiquidationResult,
        summary: &str,
    ) -> Result<ExecutionReceipt, ExecutionError> {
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
        self.persist_accepted_receipt(intent_id, &liquidation_id, &receipt)
            .await?;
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
    pub(super) async fn alert_unrecorded(&self, intent_id: &str, pending_step: &str, details: String) {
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
    pub(super) fn share_submissions_stopped(&self) -> bool {
        self.share_profile_failed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// True after a profile check that got no answer, until a later check passes.
    pub(super) fn share_profile_unverified(&self) -> bool {
        self.share_profile_unverified.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Makes share requests wait after a profile check that got no answer. Token requests go on.
    fn mark_profile_unverified(&self, error: &str, summary: &str) {
        self.share_profile_unverified
            .store(true, std::sync::atomic::Ordering::SeqCst);
        warn!("[executor] share profile check got no answer; share requests wait | {summary} | err={error}");
    }

    /// Rechecks the wallet's link to the share profile after an unanswered lookup.
    /// Clears the hold on a match and stops share submissions on a confirmed profile error.
    pub(super) async fn recheck_unverified_profile(&self, requests: &[ExecutorRequest]) {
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
    pub(super) async fn save_failed(
        &self,
        intent_id: &str,
        liquidation_id: Option<String>,
        receipt: ExecutionReceipt,
        error: &str,
    ) -> Result<ExecutionReceipt, ExecutionError> {
        self.intents
            .mark_failed(intent_id, liquidation_id, Some(receipt.clone()), error)
            .await
            .map_err(|source| ExecutionError::RecordWalletFailure {
                intent_id: intent_id.to_owned(),
                source,
            })?;
        Ok(receipt)
    }

    /// Logs a liquidation whose change or refund has not landed yet (audit L04).
    /// The pool retries a temporary failure for about nine hours, and only a
    /// pool admin can recover a payment that never lands, so the bot only reports it.
    pub(super) async fn report_unpaid_change_or_refund(&self, receipt: &ExecutionReceipt) {
        let Some(liquidation) = receipt.liquidation_result.as_ref() else {
            return;
        };
        if wallet_change_settled(receipt.request.funding, &liquidation.change_tx.status) {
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
    pub(super) async fn persist_accepted_receipt(
        &self,
        intent_id: &str,
        liquidation_id: &str,
        receipt: &ExecutionReceipt,
    ) -> Result<(), AcceptedHandoffError> {
        // The chain has already moved funds. Retry only the atomic local write,
        // never the liquidation call. Keep retries bounded within the cycle timeout.
        let mut remaining_retries = 2;
        let source = loop {
            let source = match self.intents.mark_accepted(intent_id, liquidation_id, receipt).await {
                Ok(()) => return Ok(()),
                Err(source) => source,
            };
            if remaining_retries == 0 {
                break source;
            }
            remaining_retries -= 1;
            tokio::time::sleep(Duration::from_millis(250)).await;
        };

        let mut error = AcceptedHandoffError {
            intent_id: intent_id.to_owned(),
            liquidation_id: liquidation_id.to_owned(),
            source,
            recovery_error: None,
        };
        // Preserve the successful receipt separately from the failed execution-row
        // insert. Ambiguous intents are never picked up for automatic resubmission.
        error.recovery_error = self
            .intents
            .mark_ambiguous(intent_id, &error.to_string(), Some(receipt.clone()))
            .await
            .err();
        let details = error.to_string();
        tracing::error!(intent_id, liquidation_id, receipt = ?receipt, "{details}");
        self.alert_unrecorded(intent_id, "persist-liquidation-result", details)
            .await;
        Err(error)
    }
}

/// Returns the pools where the request burns or credits supply shares, in lock order.
pub(super) fn affected_supply_pools(request: &ExecutorRequest) -> Vec<Principal> {
    let mut pools = Vec::new();
    if matches!(request.funding, SelectedFunding::Supply { .. }) {
        pools.push(request.liquidation.debt_pool_id);
    }
    if request.liquidation.collateral_share_receiver.is_some() {
        pools.push(request.liquidation.collateral_pool_id);
    }
    pools.sort_unstable();
    pools.dedup();
    pools
}

/// Returns the initial receipt display flag, including the default for failed liquidations.
pub(super) fn initial_change_received(
    funding: SelectedFunding,
    status: &ExecutionStatus,
    change_transfer: &TransferStatus,
) -> bool {
    matches!(status, ExecutionStatus::FailedLiquidation(_)) || wallet_change_settled(funding, change_transfer)
}

/// Returns true when supply funding needs no change transfer or wallet change has settled.
pub(super) fn wallet_change_settled(funding: SelectedFunding, status: &TransferStatus) -> bool {
    matches!(funding, SelectedFunding::Supply { .. }) || matches!(status, TransferStatus::Success)
}
