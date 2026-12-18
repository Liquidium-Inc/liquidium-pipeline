//! WAL rows: their status, the saved meta wrapper, and the store trait.
use anyhow::Result;
use async_trait::async_trait;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::stages::executor::ExecutionReceipt;

use super::{FinalizerMetaV2, MultiVenueAllocationSnapshot, ShareHolding};

pub(crate) const NO_ROUTE_RETRY_WINDOW_SECS: i64 = 2 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum ResultStatus {
    Enqueued = 0,
    InFlight = 1,
    Succeeded = 2,
    FailedRetryable = 3,
    FailedPermanent = 4,
    WaitingCollateral = 5,
    WaitingProfit = 6,
    /// External custody is ambiguous and must be reconciled before retrying.
    /// Pending selection deliberately excludes this status.
    OperatorRequired = 7,
    /// The committed route cannot be reconstructed with the current binary or
    /// configuration. The row is visible to operators but never auto-polled.
    Unresumable = 8,
    /// The liquidation paid the collateral as supply shares.
    /// Only the share withdraw step works on the row.
    HeldAsShares = 9,
}

impl From<i32> for ResultStatus {
    /// Unknown discriminants decode as permanently failed so a row written by a
    /// newer binary is never picked up as pending work.
    fn from(value: i32) -> Self {
        match value {
            0 => ResultStatus::Enqueued,
            1 => ResultStatus::InFlight,
            2 => ResultStatus::Succeeded,
            3 => ResultStatus::FailedRetryable,
            4 => ResultStatus::FailedPermanent,
            5 => ResultStatus::WaitingCollateral,
            6 => ResultStatus::WaitingProfit,
            7 => ResultStatus::OperatorRequired,
            8 => ResultStatus::Unresumable,
            9 => ResultStatus::HeldAsShares,
            _ => ResultStatus::FailedPermanent,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, serde::Deserialize)]
pub enum FinalizerRetryReason {
    NoRoute,
    RecoveryPreparation,
}

#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct LiqMetaWrapper {
    pub receipt: ExecutionReceipt,
    pub meta: Vec<u8>,
    #[serde(default)]
    pub finalizer_decision: Option<FinalizerDecisionSnapshot>,
    #[serde(default)]
    pub profit_snapshot: Option<WalProfitSnapshot>,
    #[serde(default)]
    pub venue_execution: Option<VenueExecutionState>,
    #[serde(default)]
    pub meta_v2: Option<FinalizerMetaV2>,
    /// The state of a share payout. It is `None` for a token payout.
    #[serde(default)]
    pub share_holding: Option<ShareHolding>,
    /// Records the first failed route search of the current retry period in Unix seconds.
    #[serde(default)]
    pub no_route_since: Option<i64>,
    /// Counts failed attempts to save a recovery transfer before submission.
    #[serde(default)]
    pub recovery_preparation_failures: u32,
    /// Records the latest preparation or route-search failure for retry pacing.
    #[serde(default)]
    pub last_retry_reason: Option<FinalizerRetryReason>,
}

impl LiqMetaWrapper {
    /// Returns true after two hours of failed route searches when no execution is committed.
    pub fn route_search_expired(&self, now: i64) -> bool {
        self.meta_v2.is_none()
            && self.venue_execution.is_none()
            && self.meta.is_empty()
            && self
                .no_route_since
                .is_some_and(|since| now.saturating_sub(since) >= NO_ROUTE_RETRY_WINDOW_SECS)
    }

    /// A wrapper that holds only the receipt, as an accepted liquidation starts.
    pub fn new(receipt: ExecutionReceipt) -> Self {
        Self {
            receipt,
            meta: Vec::new(),
            finalizer_decision: None,
            profit_snapshot: None,
            venue_execution: None,
            meta_v2: None,
            share_holding: None,
            no_route_since: None,
            recovery_preparation_failures: 0,
            last_retry_reason: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VenueExecutionState {
    pub venue: String,
    pub state: serde_json::Value,
}

impl VenueExecutionState {
    pub fn new<T: Serialize>(venue: impl Into<String>, state: &T) -> Result<Self, String> {
        Ok(Self {
            venue: venue.into(),
            state: serde_json::to_value(state).map_err(|error| format!("failed to encode venue state: {error}"))?,
        })
    }

    pub fn is_venue(&self, venue: &str) -> bool {
        self.venue == venue
    }

    pub fn decode<T: DeserializeOwned>(&self, venue: &str) -> Result<Option<T>, String> {
        if !self.is_venue(venue) {
            return Ok(None);
        }
        serde_json::from_value(self.state.clone())
            .map(Some)
            .map_err(|error| format!("failed to decode {venue} execution state: {error}"))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WalProfitSnapshot {
    pub expected_profit_raw: String,
    pub realized_profit_raw: Option<String>,
    pub debt_symbol: String,
    pub debt_decimals: u8,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FinalizerDecisionSnapshot {
    pub mode: String,
    pub chosen: String,
    pub reason: String,
    pub min_required_bps: f64,
    pub dex_preview_gross_bps: Option<f64>,
    pub dex_preview_net_bps: Option<f64>,
    pub cex_preview_gross_bps: Option<f64>,
    pub cex_preview_net_bps: Option<f64>,
    pub ts: i64,
    #[serde(default)]
    pub multi_venue_allocation: Option<MultiVenueAllocationSnapshot>,
}

#[derive(Debug, Clone)]
pub struct LiqResultRecord {
    pub id: String,
    pub status: ResultStatus,
    pub attempt: i32,
    pub error_count: i32,
    pub last_error: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub meta_json: String,
}

/// Identifies a signed watcher request saved with its share claim.
pub struct HoldingAttempt {
    pub id: ic_agent::RequestId,
    pub profile: candid::Principal,
    pub pool: candid::Principal,
    pub destination: candid::Principal,
    pub expiry: u64,
}

#[allow(dead_code)]
#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait WalStore: Send + Sync {
    /// Returns a checkpoint only before the first swap that can deliver proceeds to Main.
    async fn swap_checkpoint(
        &self,
        _id: &str,
        _owner: candid::Principal,
        _ledger: candid::Principal,
    ) -> Result<Option<crate::accounting::SwapCheckpoint>> {
        anyhow::bail!("swap accounting is unavailable in this store")
    }

    /// Saves the pre-swap observation if the same journal state still applies.
    async fn save_swap_opening(
        &self,
        _id: &str,
        _before: crate::accounting::SwapCheckpoint,
        _observed: candid::Nat,
        _expected: Option<candid::Nat>,
    ) -> Result<()> {
        anyhow::bail!("swap accounting is unavailable in this store")
    }

    /// Returns true while an unresolved supply-funded liquidation can change the pool's shares.
    async fn pending_supply_share_change(&self, pool: candid::Principal) -> Result<bool>;
    /// Returns pools with an unbounded withdrawal on any page of held or parked rows.
    async fn guarded_share_pools(&self) -> Result<std::collections::HashSet<candid::Principal>> {
        anyhow::bail!("share withdrawal guards are unavailable in this store")
    }

    /// Saves the new holding only while the original row is still current.
    async fn save_holding(
        &self,
        _prior: &LiqResultRecord,
        _next: &LiqResultRecord,
        _attempt: Option<HoldingAttempt>,
    ) -> Result<()> {
        anyhow::bail!("conditional holding updates are unavailable in this store")
    }

    async fn upsert_result(&self, row: LiqResultRecord) -> Result<()>;
    async fn get_result(&self, liq_id: &str) -> Result<Option<LiqResultRecord>>;
    async fn list_by_status(&self, status: ResultStatus, limit: usize) -> Result<Vec<LiqResultRecord>>;
    /// Rows written at or after `since_ts`, newest first, whatever their status.
    async fn list_updated_since(&self, since_ts: i64, limit: usize) -> Result<Vec<LiqResultRecord>> {
        let _ = (since_ts, limit);
        anyhow::bail!("list_updated_since is not supported by this store")
    }
    /// Rows with `status` whose id comes after `after_id`, in id order. A caller
    /// walks every row in pages by passing the last id it saw.
    async fn list_by_status_after(
        &self,
        status: ResultStatus,
        after_id: Option<String>,
        limit: usize,
    ) -> Result<Vec<LiqResultRecord>> {
        let _ = (status, after_id, limit);
        anyhow::bail!("list_by_status_after is not supported by this store")
    }
    async fn get_pending(&self, limit: usize) -> Result<Vec<LiqResultRecord>>;
    async fn update_status(&self, liq_id: &str, next: ResultStatus, bump_attempt: bool) -> Result<()>;
    /// Commits the successful liquidation and its earmarked proceeds together.
    async fn finish_with_resupply(&self, liq_id: &str, proceeds: super::resupply::DebtProceeds) -> Result<()> {
        let _ = (liq_id, proceeds);
        anyhow::bail!("automatic resupply is unavailable in this store")
    }
    async fn update_failure(
        &self,
        liq_id: &str,
        next: ResultStatus,
        last_error: String,
        bump_attempt: bool,
    ) -> Result<()>;
    async fn delete(&self, liq_id: &str) -> Result<()>;
}

pub fn now_secs() -> i64 {
    chrono::Utc::now().timestamp()
}
