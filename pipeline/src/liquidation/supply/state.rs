//! Describes queued manual supply operations and their saved outcomes.
use super::{CLOCK_MARGIN_SECS, OPERATION_REVIEW_SECS};
use crate::{
    config::ConfigTrait,
    context::PipelineContext,
    outbound::driver::{LedgerTransferAttempt, OperatorDecision},
    utils::now_ts,
};
use candid::{Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_core::{
    outbound::PreparedSend,
    tokens::{asset_id::AssetId, chain_token::ChainToken},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SupplyWallet {
    Main,
    Trader,
    Recovery,
    Bridge,
}

impl SupplyWallet {
    /// Returns the configured wallet account, including Recovery and Bridge subaccounts.
    pub fn account(self, ctx: &PipelineContext) -> Account {
        match self {
            Self::Main => ctx.config.liquidator_principal.into(),
            Self::Trader => ctx.config.trader_principal.into(),
            Self::Recovery => ctx.config.get_recovery_account(),
            Self::Bridge => ctx.config.bridge_ic_account(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum SupplyAction {
    Deposit {
        source: SupplyWallet,
        /// Keeps older journal entries readable while requiring an asset before preparing a deposit.
        asset: Option<AssetId>,
    },
    Withdraw,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SupplyRequest {
    pub id: String,
    pub pool: Principal,
    pub action: SupplyAction,
    pub amount: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SupplyCommand {
    Submit {
        request: SupplyRequest,
        owner: Principal,
        lending_canister: Principal,
        ic_url: String,
    },
    Status { id: String },
    Resolve { id: String, decision: OperatorDecision },
    Recheck { id: String },
    Refunded { id: String, receipt: String },
}

impl SupplyCommand {
    /// Rejects a submission when the worker would use a different account or network than the TUI.
    pub(super) fn check_target(&self, owner: Principal, lending: Principal, url: &str) -> Result<(), SupplyError> {
        if let Self::Submit {
            owner: expected,
            lending_canister,
            ic_url,
            ..
        } = self
            && (*expected != owner
                || *lending_canister != lending
                || ic_url.trim_end_matches('/') != url.trim_end_matches('/'))
        {
            return Err(SupplyError::Invalid(
                "wallet, Lending canister or network differs from the TUI".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn id(&self) -> &str {
        match self {
            Self::Submit { request, .. } => &request.id,
            Self::Status { id } | Self::Resolve { id, .. } | Self::Recheck { id } | Self::Refunded { id, .. } => id,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, thiserror::Error)]
pub enum SupplyError {
    #[error("invalid supply request: {0}")]
    Invalid(String),
    #[error("this pool has another supply operation in progress")]
    Busy,
    #[error("operator capacity exhausted, retry later")]
    AtCapacity,
    #[error("supply operation not found")]
    NotFound,
    #[error("supply storage failed: {0}")]
    Storage(String),
    #[error("supply control unavailable: {0}")]
    Unavailable(String),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SupplyPhase {
    /// Waits for pool, account, and amount validation before preparing an intent.
    Queued,
    /// Stores the fixed ledger transfer that settlement must reuse.
    Funding {
        prepared: PreparedSend,
        profile: Principal,
        source_account: Account,
    },
    /// Waits for pool shares after the funding transfer has a confirmed receipt.
    Crediting {
        profile: Principal,
        transfer: String,
        subaccount: Vec<u8>,
    },
    /// Stores a withdrawal intent whose acceptance is still uncertain.
    Withdrawing {
        profile: Principal,
        amount: Nat,
        expiry: u64,
        after_index: u64,
    },
    /// Tracks an accepted withdrawal until its tokens arrive in Main.
    AwaitingPayout {
        amount: Nat,
        outflow_id: String,
        after_index: u64,
    },
    Completed {
        receipt: String,
    },
    Refunded {
        receipt: String,
    },
    Rejected {
        reason: String,
    },
    /// Keeps the previous phase available for operator review.
    NeedsReview {
        reason: String,
        previous: Box<SupplyPhase>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct WithdrawalPayout {
    pub(crate) outflow_id: String,
    pub(crate) memo: Option<Vec<u8>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupplyOperation {
    pub request: SupplyRequest,
    /// Identifies Main as the lending position owner and withdrawal destination.
    pub owner: Principal,
    pub lending_canister: Principal,
    pub ic_url: String,
    pub phase: SupplyPhase,
    pub token: Option<ChainToken>,
    pub created_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) review_started_at: Option<i64>,
    pub note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) withdrawal_payout: Option<WithdrawalPayout>,
    /// Restores existing deposits as replays because their first send may have run.
    #[serde(default)]
    pub(super) funding_attempt: LedgerTransferAttempt,
    #[serde(default)]
    pub(super) credit_event_cursor: Option<u128>,
    #[serde(default)]
    pub(super) deposit_sweep: Option<u64>,
    #[serde(default)]
    pub(crate) resupply: Option<crate::persistance::resupply::ResupplyDeposit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) resupply_wallet_debit: Option<candid::Nat>,
}

impl SupplyOperation {
    pub fn new(request: SupplyRequest, owner: Principal, lending_canister: Principal, ic_url: String) -> Self {
        Self {
            request,
            owner,
            lending_canister,
            ic_url,
            phase: SupplyPhase::Queued,
            token: None,
            created_at: now_ts(),
            review_started_at: None,
            note: None,
            withdrawal_payout: None,
            credit_event_cursor: None,
            deposit_sweep: None,
            funding_attempt: LedgerTransferAttempt::First,
            resupply: None,
            resupply_wallet_debit: None,
        }
    }

    /// Returns true while the operation still needs tracking.
    pub fn active(&self) -> bool {
        !matches!(
            self.phase,
            SupplyPhase::Completed { .. } | SupplyPhase::Refunded { .. } | SupplyPhase::Rejected { .. }
        )
    }

    /// Returns true while this operation needs exclusive access to the pool.
    pub fn reserves_pool(&self) -> bool {
        self.active() && self.payout_outflow_id().is_none()
    }

    /// Returns the accepted outflow ID while its payout remains unresolved.
    pub fn payout_outflow_id(&self) -> Option<&str> {
        let phase = match &self.phase {
            SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
            phase => phase,
        };
        match phase {
            SupplyPhase::AwaitingPayout { outflow_id, .. } => Some(outflow_id),
            _ => None,
        }
    }

    /// Returns true while the worker may advance the operation without an operator decision.
    pub(super) fn can_advance(&self) -> bool {
        self.active() && !matches!(self.phase, SupplyPhase::NeedsReview { .. })
    }

    /// Starts a fresh review window without changing the audit timestamp.
    pub(super) fn restart_review(&mut self) {
        self.review_started_at = Some(now_ts());
    }

    /// Returns true after an unresolved phase has waited more than one hour.
    pub(super) fn review_due(&self) -> bool {
        now_ts().saturating_sub(self.review_started_at.unwrap_or(self.created_at)) > OPERATION_REVIEW_SECS
    }

    pub fn status(&self) -> &'static str {
        match self.phase {
            SupplyPhase::Queued => "queued",
            SupplyPhase::Funding { .. } => "funding",
            SupplyPhase::Crediting { .. } => "awaiting deposit credit",
            SupplyPhase::Withdrawing { .. } => "withdraw outcome pending",
            SupplyPhase::AwaitingPayout { .. } => "accepted, awaiting payout",
            SupplyPhase::Completed { .. } => "completed",
            SupplyPhase::Refunded { .. } => "refund confirmed by operator",
            SupplyPhase::Rejected { .. } => "rejected",
            SupplyPhase::NeedsReview { .. } => "needs review",
        }
    }

    /// Returns the saved phase only while the operation needs review.
    pub(super) fn reviewed_phase(&self) -> Result<&SupplyPhase, SupplyError> {
        match &self.phase {
            SupplyPhase::NeedsReview { previous, .. } => Ok(previous),
            _ => Err(SupplyError::Invalid(
                "only an operation needing review can be resolved".into(),
            )),
        }
    }

    /// Resumes the saved phase without creating a new transfer or withdrawal request.
    pub(super) fn recheck(&mut self) {
        if let SupplyPhase::NeedsReview { previous, .. } = &self.phase {
            self.phase = *previous.clone();
            self.restart_review();
        }
    }

    /// Closes a parked deposit credit only when the operator supplies a refund receipt.
    pub(super) fn confirm_refund(&mut self, receipt: String) -> Result<(), SupplyError> {
        let awaiting_credit = matches!(self.reviewed_phase(), Ok(SupplyPhase::Crediting { .. }));
        if receipt.trim().is_empty() || !awaiting_credit {
            return Err(SupplyError::Invalid(
                "only a deposit awaiting credit can be closed with a confirmed refund receipt".into(),
            ));
        }
        self.phase = SupplyPhase::Refunded { receipt };
        Ok(())
    }

    /// Parks an expired withdrawal when its signed call may have executed.
    pub(super) fn review_expired_withdrawal(&mut self, now: i64) {
        if let SupplyPhase::Withdrawing { expiry, .. } = self.phase
            && now > expiry as i64 + CLOCK_MARGIN_SECS
        {
            self.park("withdrawal outcome unknown; inspect Lending events for its outflow id");
        }
    }

    /// Saves the current phase for review.
    pub(super) fn park(&mut self, reason: impl Into<String>) {
        let previous = std::mem::replace(&mut self.phase, SupplyPhase::Queued);
        self.phase = SupplyPhase::NeedsReview {
            reason: reason.into(),
            previous: Box::new(previous),
        };
    }
}
