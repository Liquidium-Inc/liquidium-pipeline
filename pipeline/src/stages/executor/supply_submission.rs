use liquidium_pipeline_connectors::{
    lending::{decode_supply_liquidation, sign_supply_liquidation},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::{lending_bindings::ProtocolError, protocol_types::LiquidationStatus};

use super::{
    ExecutionReceipt, ExecutionStatus,
    execution_error::{AcceptedHandoffError, ExecutionError, journal_failure_suffix},
    supply_authorization::{SupplyAuthorizationError, prepare_supply_authorization},
};
use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    persistance::{LiquidationIntentConflict, LiquidationIntentStore},
    utils::now_ts,
};

#[derive(Debug, thiserror::Error)]
pub(super) enum SupplySubmissionError {
    #[error(transparent)]
    Authorization(#[from] SupplyAuthorizationError),
    #[error("could not sign supply ingress: {0}")]
    Signing(String),
    #[error(transparent)]
    Held(#[from] LiquidationIntentConflict),
    #[error("could not save supply intent {intent_id}: {source}")]
    SaveIntent { intent_id: String, source: anyhow::Error },
    #[error(
        "supply intent {intent_id} was rejected: {reason}{}",
        journal_failure_suffix("update liquidation journal", .journal_error.as_ref())
    )]
    Rejected {
        intent_id: String,
        reason: SupplyRejection,
        #[source]
        journal_error: Option<anyhow::Error>,
    },
    #[error(
        "supply intent {intent_id} needs reconciliation: {reason}{}",
        journal_failure_suffix("update liquidation journal", .journal_error.as_ref())
    )]
    Ambiguous {
        intent_id: String,
        reason: String,
        #[source]
        journal_error: Option<anyhow::Error>,
    },
    #[error(
        "accepted supply intent {intent_id} needs reconciliation: {handoff}",
        intent_id = .0.intent_id,
        handoff = .0
    )]
    AcceptedHandoffFailed(#[from] AcceptedHandoffError),
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SupplyRejection {
    #[error("authorization expired before sending")]
    Expired,
    #[error("canister refused the request: {0:?}")]
    Canister(Box<ProtocolError>),
}

impl<A: PipelineAgent, D: LiquidationIntentStore> BasicExecutor<A, D> {
    /// Returns per-request outcomes and surfaces failures to save the journal or execution row.
    pub(super) async fn execute_supply_liquidation(
        &self,
        request: ExecutorRequest,
    ) -> Result<ExecutionReceipt, ExecutionError> {
        let error = match self.submit_supply_liquidation(&request).await {
            Ok(receipt) => return Ok(receipt),
            Err(error) => error,
        };
        match &error {
            SupplySubmissionError::Rejected {
                journal_error: Some(_), ..
            }
            | SupplySubmissionError::Ambiguous {
                journal_error: Some(_), ..
            }
            | SupplySubmissionError::SaveIntent { .. }
            | SupplySubmissionError::AcceptedHandoffFailed(_) => Err(error.into()),
            SupplySubmissionError::Ambiguous {
                journal_error: None, ..
            } => Ok(ExecutionReceipt {
                request,
                liquidation_result: None,
                status: ExecutionStatus::LiquidationCallFailed(error.to_string()),
                change_received: true,
            }),
            SupplySubmissionError::Authorization(_)
            | SupplySubmissionError::Signing(_)
            | SupplySubmissionError::Held(_)
            | SupplySubmissionError::Rejected {
                journal_error: None, ..
            } => Ok(Self::no_repayment_receipt(request, error.to_string())),
        }
    }

    /// Saves the signed ingress before sending and hands accepted supply results to the execution queue.
    pub(super) async fn submit_supply_liquidation(
        &self,
        request: &ExecutorRequest,
    ) -> Result<ExecutionReceipt, SupplySubmissionError> {
        let authorization = prepare_supply_authorization(
            self.agent.as_ref(),
            &self.lending_canister,
            request,
            &self.liquidation_funding,
        )
        .await?;
        let update = sign_supply_liquidation(&self.agent.agent(), self.lending_canister, &authorization)
            .map_err(SupplySubmissionError::Signing)?;
        let intent_id = uuid::Uuid::new_v4().to_string();
        if let Err(source) = self
            .intents
            .create_supply_submitting(&intent_id, request, &update)
            .await
        {
            return Err(match source.downcast::<LiquidationIntentConflict>() {
                Ok(conflict) => conflict.into(),
                Err(source) => SupplySubmissionError::SaveIntent { intent_id, source },
            });
        }

        if now_ts() as u64 >= authorization.data.expiry_timestamp {
            return Err(self.reject_supply_intent(intent_id, SupplyRejection::Expired).await);
        }

        let reply = match self.agent.call_signed_update(&update).await {
            Ok(reply) => reply,
            Err(error) => return Err(self.supply_outcome_unknown(intent_id, error).await),
        };
        let mut result = match decode_supply_liquidation(&reply) {
            Ok(Ok(result)) => result,
            Ok(Err(reason)) => {
                return Err(self
                    .reject_supply_intent(intent_id, SupplyRejection::Canister(Box::new(reason)))
                    .await);
            }
            Err(error) => {
                return Err(self
                    .supply_outcome_unknown(intent_id, format!("invalid supply reply: {error}"))
                    .await);
            }
        };
        if result.funding.funding_profile != authorization.data.funding_profile
            || result.funding.burned_supply_shares == 0u8
            || result.liquidation.amounts.debt_repaid == 0u8
            || result.liquidation.amounts.debt_repaid > authorization.data.liquidation.debt_amount
            || matches!(result.liquidation.status, LiquidationStatus::FailedLiquidation(_))
            || result
                .liquidation
                .supply_funding
                .as_ref()
                .is_some_and(|funding| funding != &result.funding)
        {
            return Err(self
                .supply_outcome_unknown(intent_id, "inconsistent supply liquidation reply".into())
                .await);
        }
        result.liquidation.supply_funding = Some(result.funding);
        let liquidation_id = result.liquidation.id.to_string();
        let receipt = ExecutionReceipt::from_result(request.clone(), result.liquidation);
        self.persist_accepted_receipt(&intent_id, &liquidation_id, &receipt)
            .await?;
        Ok(receipt)
    }

    /// Closes a supply intent when repayment was refused or the update was never sent.
    async fn reject_supply_intent(&self, intent_id: String, reason: SupplyRejection) -> SupplySubmissionError {
        let journal_error = self
            .intents
            .mark_failed(&intent_id, None, None, &reason.to_string())
            .await
            .err();
        SupplySubmissionError::Rejected {
            intent_id,
            reason,
            journal_error,
        }
    }

    /// Leaves the saved ingress available for recovery after a call may have executed.
    async fn supply_outcome_unknown(&self, intent_id: String, reason: String) -> SupplySubmissionError {
        let journal_error = self.intents.mark_ambiguous(&intent_id, &reason, None).await.err();
        self.alert_unrecorded(
            &intent_id,
            "supply-liquidation-unanswered",
            format!(
                "Supply repayment may have executed: {reason}. Reconcile the saved ingress for intent {intent_id}."
            ),
        )
        .await;
        SupplySubmissionError::Ambiguous {
            intent_id,
            reason,
            journal_error,
        }
    }
}
