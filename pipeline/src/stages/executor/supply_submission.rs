use liquidium_pipeline_connectors::{
    lending::{decode_supply_liquidation, sign_supply_liquidation},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::{lending_bindings::ProtocolError, protocol_types::LiquidationStatus};

use super::ExecutionReceipt;
use super::supply_authorization::{SupplyAuthorizationError, prepare_supply_authorization};
use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::funding_policy::FundingConfig,
    persistance::LiquidationIntentStore,
    utils::now_ts,
};

#[derive(Debug, thiserror::Error)]
pub(super) enum SupplySubmissionError {
    #[error(transparent)]
    Authorization(#[from] SupplyAuthorizationError),
    #[error("could not sign supply ingress: {0}")]
    Signing(String),
    #[error("could not save supply intent {intent_id}: {source}")]
    SaveIntent { intent_id: String, source: anyhow::Error },
    #[error("supply intent {intent_id} was rejected: {reason}")]
    Rejected {
        intent_id: String,
        reason: SupplyRejection,
        journal_error: Option<anyhow::Error>,
    },
    #[error("supply intent {intent_id} needs reconciliation: {reason}")]
    Ambiguous {
        intent_id: String,
        reason: String,
        journal_error: Option<anyhow::Error>,
    },
    #[error("accepted supply intent {intent_id} needs reconciliation: {reason}")]
    AcceptedHandoffFailed { intent_id: String, reason: String },
}

#[derive(Debug, thiserror::Error)]
pub(super) enum SupplyRejection {
    #[error("authorization expired before sending")]
    Expired,
    #[error("canister refused the request: {0:?}")]
    Canister(Box<ProtocolError>),
}

impl<A: PipelineAgent, D: LiquidationIntentStore> BasicExecutor<A, D> {
    /// Saves the signed ingress before sending and hands accepted supply results to the execution queue.
    pub(super) async fn submit_supply_liquidation(
        &self,
        request: &ExecutorRequest,
        config: &FundingConfig,
    ) -> Result<ExecutionReceipt, SupplySubmissionError> {
        let authorization =
            prepare_supply_authorization(self.agent.as_ref(), &self.lending_canister, request, config).await?;
        let update = sign_supply_liquidation(&self.agent.agent(), self.lending_canister, &authorization)
            .map_err(SupplySubmissionError::Signing)?;
        let intent_id = uuid::Uuid::new_v4().to_string();
        if let Err(source) = self
            .intents
            .create_supply_submitting(&intent_id, request, &update)
            .await
        {
            return Err(SupplySubmissionError::SaveIntent { intent_id, source });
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
        if let Err(reason) = self
            .persist_accepted_receipt(&intent_id, &liquidation_id, &receipt)
            .await
        {
            return Err(SupplySubmissionError::AcceptedHandoffFailed { intent_id, reason });
        }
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
        SupplySubmissionError::Ambiguous {
            intent_id,
            reason,
            journal_error,
        }
    }
}
