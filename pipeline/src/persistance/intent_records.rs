//! Tracks liquidation requests and Main transfers in the same intent journal.
use anyhow::Result;
use async_trait::async_trait;
use ic_agent::agent::signed::SignedUpdate;

use crate::executors::executor::ExecutorRequest;
use crate::liquidation::{share_position_adapter::SharePosition, supply_reservations::SupplyPositionKey};
use crate::stages::executor::ExecutionReceipt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum LiquidationIntentStatus {
    Submitting = 0,
    Accepted = 1,
    Failed = 2,
    Ambiguous = 3,
    MainPending = 4,
    MainResolved = 5,
    MainTopUp = 6,
}

impl TryFrom<i32> for LiquidationIntentStatus {
    type Error = anyhow::Error;

    fn try_from(value: i32) -> Result<Self> {
        match value {
            0 => Ok(Self::Submitting),
            1 => Ok(Self::Accepted),
            2 => Ok(Self::Failed),
            3 => Ok(Self::Ambiguous),
            4 => Ok(Self::MainPending),
            5 => Ok(Self::MainResolved),
            6 => Ok(Self::MainTopUp),
            _ => anyhow::bail!("unknown liquidation intent status {value}"),
        }
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum LiquidationIntentConflict {
    #[error("intent {intent_id} must be resolved for this borrower and debt pool")]
    Position { intent_id: String },
    #[error("supply intent {intent_id} must be resolved for funding profile {profile}")]
    FundingProfile {
        intent_id: String,
        profile: candid::Principal,
    },
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct LiquidationIntentRecord {
    pub intent_id: String,
    pub liquidation_id: Option<String>,
    pub status: LiquidationIntentStatus,
    pub request_json: String,
    pub receipt_json: Option<String>,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[allow(dead_code)]
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait LiquidationIntentStore: Send + Sync + 'static {
    /// Returns true while a manual supply operation owns this pool.
    async fn main_approval_allowed(&self, ledger: candid::Principal) -> Result<bool>;
    async fn manual_supply_busy(&self, pool: candid::Principal) -> Result<bool>;
    async fn supply_ceiling_needs_reconciliation(&self, key: SupplyPositionKey) -> Result<bool>;
    /// Saves a consensus-backed position balance while the pool lock excludes new mutations.
    async fn reconcile_supply_ceiling(&self, key: SupplyPositionKey, position: &SharePosition) -> Result<()>;

    /// Saves a wallet intent unless it would replace an unresolved supply liquidation.
    async fn create_submitting(&self, intent_id: &str, request: &ExecutorRequest) -> Result<()>;
    /// Creates an unreserved intent for legacy journal tests.
    #[cfg(test)]
    async fn create_supply_submitting(
        &self,
        intent_id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
    ) -> Result<()>;
    async fn create_reserved_supply_submitting(
        &self,
        intent_id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
        position: &SharePosition,
    ) -> Result<()>;
    /// Reads the original signed request and ingress request ID for reconciliation.
    async fn wallet_ingress(&self, id: &str) -> Result<Option<SignedUpdate>>;
    async fn supply_read_checkpoint(&self, intent_id: &str) -> Result<Option<(candid::Nat, i64)>>;
    async fn get_supply_ingress(&self, intent_id: &str) -> Result<Option<SignedUpdate>>;
    async fn mark_accepted(&self, intent_id: &str, liquidation_id: &str, receipt: &ExecutionReceipt) -> Result<()>;
    async fn mark_failed(
        &self,
        intent_id: &str,
        liquidation_id: Option<String>,
        receipt: Option<ExecutionReceipt>,
        error: &str,
    ) -> Result<()>;
    /// Closes a supply ingress with verified absence only while no acceptance is saved.
    async fn record_supply_intent_absent(&self, intent_id: &str, evidence: &str) -> Result<()>;
    /// Marks a submission ambiguous or keeps a recovered receipt on an open intent for that liquidation.
    async fn mark_ambiguous(&self, intent_id: &str, error: &str, receipt: Option<ExecutionReceipt>) -> Result<()>;
    async fn recover_submitting_as_ambiguous(&self, reason: &str) -> Result<usize>;
    /// Returns the entries whose call outcome the bot does not know, oldest first.
    async fn list_ambiguous(&self) -> Result<Vec<LiquidationIntentRecord>>;
    /// Returns ambiguous or timed-out supply intents with saved ingress for certified status checks.
    async fn list_ambiguous_supply(&self) -> Result<Vec<LiquidationIntentRecord>>;
    async fn get_intent(&self, intent_id: &str) -> Result<Option<LiquidationIntentRecord>>;
    /// Returns the entry that holds `liquidation_id`, in any status.
    /// The column is unique, so at most one entry holds it.
    async fn intent_for_liquidation(&self, liquidation_id: &str) -> Result<Option<LiquidationIntentRecord>>;
}
