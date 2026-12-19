use async_trait::async_trait;
use candid::{Nat, Principal};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    persistance::{LiqMetaWrapper, LiqResultRecord, WalStore},
    stages::executor::ExecutionReceipt,
    swappers::model::SwapExecution,
};

/// Why a finalization failed, and what the pipeline must do about the row.
///
/// The variant *is* the decision. A finalizer knows which case it is raising at
/// the point it raises it, so that knowledge travels with the error instead of
/// being re-derived downstream — rewording a message must never change how a
/// row is scheduled.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum FinalizerError {
    /// Defers a quote when Trader can no longer fund it.
    #[error("{0}")]
    TraderUnavailable(String),
    /// Retries a journal failure before any route has started.
    #[error("{0}")]
    RoutePersistence(String),
    /// Parks invalid swap inputs before committing any funds.
    #[error("{0}")]
    InvalidRoute(String),
    /// A transient failure. Retry until the budget runs out.
    #[error("{0}")]
    Retryable(String),
    /// Retryable, but raised while a venue leg may still hold the liquidation's
    /// funds. Exhausting the retry budget must park the row for an operator
    /// rather than fail it permanently, because a permanently failed row leaves
    /// the runnable queue and nothing would ever return that custody.
    #[error("{0}")]
    VenueCustody(String),
    /// Retries when no venue offers an acceptable swap and the collateral is still ours.
    /// Slows down after repeated misses and sweeps to recovery after two hours.
    #[error("{0}")]
    NoRoute(String),
    /// Retries a failure to save a new recovery transfer before submission, using its own bounded budget.
    #[error("{0}")]
    RecoveryPreparation(String),
    /// This liquidation can never be finalized. Fail it and stop.
    #[error("{0}")]
    Permanent(String),
    /// A bad-debt purchase whose output fell under a venue's amount floor. The
    /// stage accepts it as finalized when the row was bought as bad debt.
    #[error("{0}")]
    BadDebtAmountFloor(String),
    /// The committed row cannot be reconstructed by this binary or
    /// configuration — a version or invariant the current code cannot read.
    ///
    /// Nothing about the liquidation is wrong, so it must not be failed: the
    /// row is parked for an operator, who can downgrade or fix config and
    /// requeue it. Startup already treats the same condition this way in
    /// `park_unresumable_committed_rows`.
    #[error("{0}")]
    Unresumable(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalizerResult {
    // Optional swap; non-swap finalizers can leave this as None
    pub swap_result: Option<SwapExecution>,
    pub finalized: bool,
    #[serde(default)]
    pub operator_required: bool,
    #[serde(default)]
    pub swapper: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    /// What happened to the collateral when no venue could swap it. `None` for every other row.
    #[serde(default)]
    pub unswapped: Option<UnswappedCollateral>,
}

/// What happened to collateral that no venue could swap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UnswappedCollateral {
    /// It went to the recovery account.
    Recovered,
    /// It is below its own transfer fee, so it stays in the trader account.
    Kept,
}

/// The swapper of a finished row whose collateral no venue could swap. `unswapped` says where that collateral is.
pub const RECOVERY_SWAPPER: &str = "recovery";

impl FinalizerResult {
    /// A finished liquidation with no swap result: no swap was needed, or the
    /// stage accepted a failure as final.
    pub fn finished_without_swap(swapper: Option<String>, reason: Option<String>) -> Self {
        Self {
            swap_result: None,
            finalized: true,
            operator_required: false,
            swapper,
            reason,
            unswapped: None,
        }
    }
}

/// Plumbing failures — a WAL write, an encode, a decode — carry no decision of
/// their own, so they default to retryable. Deciding a row's fate is done by
/// naming a variant explicitly; nothing is inferred from the message.
impl From<String> for FinalizerError {
    fn from(message: String) -> Self {
        FinalizerError::Retryable(message)
    }
}

impl FinalizerError {
    /// The variant name alone, for logs that already print the message.
    pub fn kind(&self) -> &'static str {
        match self {
            FinalizerError::RoutePersistence(_) => "RoutePersistence",
            FinalizerError::InvalidRoute(_) => "InvalidRoute",
            FinalizerError::TraderUnavailable(_) => "TraderUnavailable",
            FinalizerError::Retryable(_) => "Retryable",
            FinalizerError::VenueCustody(_) => "VenueCustody",
            FinalizerError::NoRoute(_) => "NoRoute",
            FinalizerError::RecoveryPreparation(_) => "RecoveryPreparation",
            FinalizerError::Permanent(_) => "Permanent",
            FinalizerError::BadDebtAmountFloor(_) => "BadDebtAmountFloor",
            FinalizerError::Unresumable(_) => "Unresumable",
        }
    }

    pub fn message(&self) -> &str {
        match self {
            FinalizerError::RoutePersistence(message)
            | FinalizerError::InvalidRoute(message)
            | FinalizerError::TraderUnavailable(message)
            | FinalizerError::Retryable(message)
            | FinalizerError::VenueCustody(message)
            | FinalizerError::NoRoute(message)
            | FinalizerError::RecoveryPreparation(message)
            | FinalizerError::Permanent(message)
            | FinalizerError::BadDebtAmountFloor(message)
            | FinalizerError::Unresumable(message) => message,
        }
    }
}

#[async_trait]
pub trait RouteCommit: Sync {
    /// Checks the saved intermediate credit before a committed route spends it.
    async fn check_hop(&self, id: &str, ledger: Principal, amount: &Nat) -> Result<(), String>;

    /// Saves the first route only after checking that its funds are still available.
    async fn commit(&self, row: &mut LiqResultRecord, plan: &LiqMetaWrapper) -> Result<(), FinalizerError>;
}

#[async_trait]
pub trait Finalizer: Send + Sync {
    async fn finalize_with(
        &self,
        wal: &dyn WalStore,
        receipt: ExecutionReceipt,
        routes: &dyn RouteCommit,
    ) -> Result<FinalizerResult, FinalizerError>;

    #[cfg(test)]
    async fn finalize(&self, wal: &dyn WalStore, receipt: ExecutionReceipt) -> Result<FinalizerResult, FinalizerError> {
        self.finalize_with(wal, receipt, &wal).await
    }
}

#[cfg(test)]
#[async_trait]
impl RouteCommit for &dyn WalStore {
    async fn check_hop(&self, _: &str, _: Principal, _: &Nat) -> Result<(), String> {
        Ok(())
    }

    async fn commit(&self, row: &mut LiqResultRecord, plan: &LiqMetaWrapper) -> Result<(), FinalizerError> {
        row.updated_at = crate::utils::now_ts();
        crate::wal::encode_meta(row, plan)?;
        self.upsert_result(row.clone()).await.map_err(|e| e.to_string())?;
        Ok(())
    }
}
