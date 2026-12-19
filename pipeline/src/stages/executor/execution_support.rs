use std::{sync::Arc, time::Duration};

use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::TransferStatus;

use super::{ExecutionReceipt, ExecutionStatus, execution_error::AcceptedHandoffError};
use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::funding_policy::SelectedFunding,
    persistance::LiquidationIntentStore,
    watchdog::WatchdogEvent,
};

struct CancelledSubmission<D: LiquidationIntentStore + 'static> {
    store: Arc<D>,
    intent_id: Option<String>,
}

impl<D: LiquidationIntentStore + 'static> Drop for CancelledSubmission<D> {
    fn drop(&mut self) {
        let Some(intent_id) = self.intent_id.take() else { return };
        let store = self.store.clone();
        tokio::spawn(async move {
            if let Err(error) = store
                .mark_ambiguous(&intent_id, "liquidation submission cancelled", None)
                .await
            {
                tracing::debug!(
                    intent_id,
                    "Could not mark cancelled liquidation submission ambiguous: {error:#}"
                );
            }
        });
    }
}

impl<A: PipelineAgent, D: LiquidationIntentStore> BasicExecutor<A, D> {
    /// Marks an admitted intent ambiguous if the executor drops its in-flight submission.
    pub(super) async fn await_submission<T>(&self, id: &str, work: impl Future<Output = T>) -> T {
        let mut interrupted = CancelledSubmission {
            store: self.intents.clone(),
            intent_id: Some(id.to_owned()),
        };
        let result = work.await;
        interrupted.intent_id = None;
        result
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
