use std::{sync::Arc, time::Duration};

use ic_agent::agent::signed::SignedUpdate;
use liquidium_pipeline_connectors::{
    lending::{accepted_supply_liquidation, decode_supply_liquidation, sign_supply_liquidation},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::{
    lending_bindings::ProtocolError, protocol_types::SignedLiquidateFromSupplyRequest,
};

use super::{
    ExecutionReceipt, ExecutionStatus,
    execution_error::{AcceptedHandoffError, ExecutionError, journal_failure_suffix},
    execution_support::affected_supply_pools,
    supply_authorization::{SupplyAuthorizationError, prepare_supply_authorization},
};
use crate::{
    executors::{basic::basic_executor::BasicExecutor, executor::ExecutorRequest},
    liquidation::{
        share_position_adapter::{ledger_of, read_share_position},
        supply_lock,
        supply_reservations::{SupplyPositionKey, SupplyReservationError},
    },
    persistance::{LiquidationIntentConflict, LiquidationIntentStore, supply_reservations::SupplyJournalBlock},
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
    #[error(transparent)]
    JournalHold(#[from] SupplyJournalBlock),
    #[error(transparent)]
    Capacity(#[from] SupplyReservationError),
    #[error("could not reconcile the funding position: {0}")]
    Position(String),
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

struct CancelledSupplySubmission<D: LiquidationIntentStore + 'static> {
    store: Arc<D>,
    intent_id: Option<String>,
}

impl<D: LiquidationIntentStore + 'static> Drop for CancelledSupplySubmission<D> {
    fn drop(&mut self) {
        let Some(intent_id) = self.intent_id.take() else { return };
        let store = self.store.clone();
        tokio::spawn(async move {
            if let Err(error) = store
                .mark_ambiguous(&intent_id, "supply submission cancelled", None)
                .await
            {
                tracing::debug!(
                    intent_id,
                    "Could not mark cancelled supply submission ambiguous: {error:#}"
                );
            }
        });
    }
}

impl<A: PipelineAgent, D: LiquidationIntentStore + 'static> BasicExecutor<A, D> {
    /// Saves an amount-based claim before submitting the signed ingress.
    pub(super) async fn execute_supply_liquidation(
        &self,
        request: ExecutorRequest,
    ) -> Result<ExecutionReceipt, ExecutionError> {
        let pools = affected_supply_pools(&request);
        for &pool in &pools {
            // Checks again in the journal transaction after the position and authorization reads.
            if self
                .intents
                .manual_supply_busy(pool)
                .await
                .map_err(|source| ExecutionError::CheckManualSupply { pool, source })?
            {
                return Ok(Self::no_repayment_receipt(
                    request,
                    format!("pool {pool} has a manual supply operation in progress"),
                ));
            }
        }
        let error = match self.reserve_and_submit_supply(&request, &pools).await {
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
            | SupplySubmissionError::JournalHold(_)
            | SupplySubmissionError::Capacity(_)
            | SupplySubmissionError::Position(_)
            | SupplySubmissionError::Rejected {
                journal_error: None, ..
            } => Ok(Self::no_repayment_receipt(request, error.to_string())),
        }
    }

    async fn sign_supply_request(
        &self,
        request: &ExecutorRequest,
    ) -> Result<(SignedLiquidateFromSupplyRequest, SignedUpdate), SupplySubmissionError> {
        let authorization = prepare_supply_authorization(
            self.agent.as_ref(),
            &self.lending_canister,
            request,
            &self.liquidation_funding,
        )
        .await?;
        let update = sign_supply_liquidation(&self.agent.agent(), self.lending_canister, &authorization)
            .map_err(SupplySubmissionError::Signing)?;
        Ok((authorization, update))
    }

    pub(super) async fn reserve_and_submit_supply(
        &self,
        request: &ExecutorRequest,
        pools: &[candid::Principal],
    ) -> Result<ExecutionReceipt, SupplySubmissionError> {
        let (authorization, update) = self.sign_supply_request(request).await?;
        let key = SupplyPositionKey {
            profile: authorization.data.funding_profile,
            pool: request.liquidation.debt_pool_id,
        };
        let ledger = ledger_of(&request.debt_asset).map_err(SupplySubmissionError::Position)?;
        let read = |replicated| async move {
            tokio::time::timeout(
                Duration::from_secs(10),
                read_share_position(
                    self.agent.as_ref(),
                    self.lending_canister,
                    key.profile,
                    key.pool,
                    ledger,
                    replicated,
                ),
            )
            .await
            .map_err(|_| SupplySubmissionError::Position("position read timed out".into()))?
            .map_err(SupplySubmissionError::Position)
        };
        let observed = read(false).await?;
        let intent_id = uuid::Uuid::new_v4().to_string();
        let mut guards = Vec::with_capacity(pools.len());
        for &pool in pools {
            guards.push(supply_lock::acquire(pool).await);
        }
        let position = if self
            .intents
            .supply_ceiling_needs_reconciliation(key)
            .await
            .map_err(|error| supply_intake_error(&intent_id, error))?
        {
            let position = read(true).await?;
            self.intents
                .reconcile_supply_ceiling(key, &position)
                .await
                .map_err(|error| supply_intake_error(&intent_id, error))?;
            position
        } else {
            observed
        };
        self.intents
            .create_reserved_supply_submitting(&intent_id, request, &update, &position)
            .await
            .map_err(|error| supply_intake_error(&intent_id, error))?;
        let mut interrupted = CancelledSupplySubmission {
            store: self.intents.clone(),
            intent_id: Some(intent_id.clone()),
        };
        drop(guards);
        let result = self
            .send_supply_ingress(intent_id, request, authorization, update)
            .await;
        interrupted.intent_id = None;
        result
    }

    async fn send_supply_ingress(
        &self,
        intent_id: String,
        request: &ExecutorRequest,
        authorization: SignedLiquidateFromSupplyRequest,
        update: SignedUpdate,
    ) -> Result<ExecutionReceipt, SupplySubmissionError> {
        if now_ts() as u64 >= authorization.data.expiry_timestamp {
            return Err(self.reject_supply_intent(intent_id, SupplyRejection::Expired).await);
        }

        let reply = match self.agent.call_signed_update(&update).await {
            Ok(reply) => reply,
            Err(error) => return Err(self.supply_outcome_unknown(intent_id, error).await),
        };
        let result = match decode_supply_liquidation(&reply) {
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
        let liquidation = match accepted_supply_liquidation(
            result,
            authorization.data.funding_profile,
            &authorization.data.liquidation.debt_amount,
        ) {
            Ok(liquidation) => liquidation,
            Err(error) => return Err(self.supply_outcome_unknown(intent_id, error.to_string()).await),
        };
        let liquidation_id = liquidation.id.to_string();
        let receipt = ExecutionReceipt::from_result(request.clone(), liquidation);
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

fn supply_intake_error(intent_id: &str, source: anyhow::Error) -> SupplySubmissionError {
    let source = match source.downcast::<LiquidationIntentConflict>() {
        Ok(conflict) => return conflict.into(),
        Err(source) => source,
    };
    let source = match source.downcast::<SupplyJournalBlock>() {
        Ok(conflict) => return conflict.into(),
        Err(source) => source,
    };
    match source.downcast::<SupplyReservationError>() {
        Ok(conflict) => conflict.into(),
        Err(source) => SupplySubmissionError::SaveIntent {
            intent_id: intent_id.to_owned(),
            source,
        },
    }
}
