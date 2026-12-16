use candid::Principal;

use super::supply_submission::SupplySubmissionError;

#[derive(Debug, thiserror::Error)]
pub(super) enum ExecutionError {
    #[error("could not check manual supply for pool {pool}: {source}")]
    CheckManualSupply { pool: Principal, source: anyhow::Error },
    #[error("could not encode wallet liquidation request: {0}")]
    EncodeWalletRequest(#[from] candid::Error),
    #[error("failed to persist liquidation intent {intent_id}: {source}")]
    SaveWalletIntent { intent_id: String, source: anyhow::Error },
    #[error("failed to mark liquidation intent {intent_id} failed: {source}")]
    RecordWalletFailure { intent_id: String, source: anyhow::Error },
    #[error("failed to mark liquidation intent {intent_id} ambiguous: {source}")]
    RecordWalletAmbiguity { intent_id: String, source: anyhow::Error },
    #[error(transparent)]
    AcceptedHandoff(#[from] AcceptedHandoffError),
    #[error(transparent)]
    Supply(#[from] SupplySubmissionError),
}

#[derive(Debug, thiserror::Error)]
#[error(
    "liquidation {liquidation_id} succeeded on-chain but intent {intent_id} could not be accepted: {source}; operator reconciliation required; do not resubmit{}",
    journal_failure_suffix("persist ambiguous state", .recovery_error.as_ref())
)]
pub(super) struct AcceptedHandoffError {
    pub(super) intent_id: String,
    pub(super) liquidation_id: String,
    pub(super) source: anyhow::Error,
    pub(super) recovery_error: Option<anyhow::Error>,
}

/// Appends the journal failure when an outcome could not be saved.
pub(super) fn journal_failure_suffix(operation: &str, error: Option<&anyhow::Error>) -> String {
    error.map_or_else(String::new, |error| format!("; could not {operation}: {error}"))
}
