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
    Resupply,
    Trader,
    Recovery,
    Bridge,
}

impl SupplyWallet {
    /// Returns the configured wallet account, including Recovery and Bridge subaccounts.
    pub fn account(self, ctx: &PipelineContext) -> Account {
        match self {
            Self::Main => ctx.config.liquidator_principal.into(),
            Self::Resupply => ctx.config.resupply_principal.into(),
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

impl SupplyAction {
    pub(crate) fn uses_trader(&self) -> bool {
        matches!(
            self,
            Self::Deposit {
                source: SupplyWallet::Trader,
                ..
            }
        )
    }

    pub(crate) fn uses_resupply(&self) -> bool {
        matches!(
            self,
            Self::Deposit {
                source: SupplyWallet::Resupply,
                ..
            }
        )
    }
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        shares_before: Option<Nat>,
        amount: Nat,
        expiry: u64,
    },
    /// Confirms the share debit without claiming that Main has received the tokens.
    Accepted {
        withdrawal: crate::persistance::AcceptedWithdrawal,
    },
    Completed {
        receipt: String,
    },
    /// Records a rejected sweep without assuming its refund has reached the wallet.
    DepositRejected {
        transfer: String,
        event: u128,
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
    #[serde(default)]
    pub(crate) withdrawal_ingress: Option<ic_agent::RequestId>,
    #[serde(default)]
    pub(crate) withdrawal_claim: Option<(Principal, Nat)>,
    #[serde(default)]
    pub(crate) deposit_profile: Option<Principal>,
    #[serde(default)]
    pub(crate) transfer_ingress: Option<ic_agent::RequestId>,
    #[serde(skip)]
    pub(crate) wallet_funds: Option<crate::liquidation::funding_policy::WalletFunds>,
    /// Restores existing deposits as replays because their first send may have run.
    #[serde(default)]
    pub(super) funding_attempt: LedgerTransferAttempt,
    #[serde(default, rename = "verified_credit_event_cursor")]
    pub(super) credit_event_cursor: Option<u128>,
    #[serde(default, rename = "verified_deposit_sweep")]
    pub(super) deposit_sweep: Option<u64>,
    #[serde(default)]
    pub(super) sweep_scan: super::deposit_credit::SweepScan,
}

impl SupplyOperation {
    pub(super) fn matches_config(&self, owner: Principal, lending: Principal, url: &str) -> bool {
        self.owner == owner
            && self.lending_canister == lending
            && self.ic_url.trim_end_matches('/') == url.trim_end_matches('/')
    }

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
            withdrawal_ingress: None,
            withdrawal_claim: None,
            deposit_profile: None,
            transfer_ingress: None,
            wallet_funds: None,
            credit_event_cursor: None,
            deposit_sweep: None,
            sweep_scan: Default::default(),
            funding_attempt: LedgerTransferAttempt::First,
        }
    }

    /// Returns true while the operation still needs tracking.
    pub fn active(&self) -> bool {
        !matches!(
            self.phase,
            SupplyPhase::Accepted { .. }
                | SupplyPhase::Completed { .. }
                | SupplyPhase::DepositRejected { .. }
                | SupplyPhase::Refunded { .. }
                | SupplyPhase::Rejected { .. }
        )
    }

    /// Counts the confirmed funding transfer and the pool sweep when there is evidence of each.
    pub(crate) fn refill_fee_count(&self) -> u8 {
        if !self.request.action.uses_resupply() {
            return 0;
        }
        match self.effective_phase() {
            SupplyPhase::Completed { .. } | SupplyPhase::DepositRejected { .. } | SupplyPhase::Refunded { .. } => 2,
            SupplyPhase::Crediting { .. } => 1 + u8::from(self.deposit_sweep.is_some()),
            _ => 0,
        }
    }

    /// Returns true while this operation needs exclusive access to the pool.
    pub fn reserves_pool(&self) -> bool {
        self.active() && self.withdrawal_claim.is_none()
    }

    /// Returns the underlying phase while review pauses automatic work.
    pub(crate) fn effective_phase(&self) -> &SupplyPhase {
        match &self.phase {
            SupplyPhase::NeedsReview { previous, .. } => previous,
            phase => phase,
        }
    }

    /// Releases an unsent refill after the review window so a fresh balance can be sized again.
    pub(super) fn expire_unsent_refill(&mut self) -> bool {
        if let Some(rejected) = self.expired_refill(self.funding_attempt) {
            self.phase = rejected;
            return true;
        }
        false
    }

    /// Checks the original creation deadline even after an operator recheck.
    pub(super) fn expired_refill(&self, attempt: LedgerTransferAttempt) -> Option<SupplyPhase> {
        (self.request.action.uses_resupply()
            && matches!(self.phase, SupplyPhase::Funding { .. })
            && attempt == LedgerTransferAttempt::First
            && self.transfer_ingress.is_none()
            && now_ts().saturating_sub(self.created_at) > OPERATION_REVIEW_SECS)
            .then(|| SupplyPhase::Rejected {
                reason: "refill expired before submission".into(),
            })
    }

    /// Returns true while the worker may advance the operation without an operator decision.
    pub(super) fn can_advance(&self) -> bool {
        self.active()
            && (!matches!(self.phase, SupplyPhase::NeedsReview { .. })
                || (self.request.action.uses_resupply()
                    && matches!(self.effective_phase(), SupplyPhase::Crediting { .. })))
    }

    /// Starts a fresh review window without changing the audit timestamp.
    pub(super) fn restart_review(&mut self) {
        self.review_started_at = Some(now_ts());
    }

    /// Returns true after an unresolved phase has waited more than one hour.
    pub(super) fn review_due(&self) -> bool {
        self.review_due_at(now_ts())
    }

    fn review_due_at(&self, now: i64) -> bool {
        now.saturating_sub(self.review_started_at.unwrap_or(self.created_at)) > OPERATION_REVIEW_SECS
    }

    pub fn status(&self) -> &'static str {
        match self.phase {
            SupplyPhase::Queued => "queued",
            SupplyPhase::Funding { .. } => "funding",
            SupplyPhase::Crediting { .. } => "awaiting deposit credit",
            SupplyPhase::Withdrawing { .. } => "withdraw outcome pending",
            SupplyPhase::Accepted { .. } => "accepted",
            SupplyPhase::Completed { .. } => "completed",
            SupplyPhase::DepositRejected { .. } => "deposit rejected by Lending",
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

    /// Retries signed withdrawals until the review deadline and parks calls without a request ID at expiry.
    pub(super) fn review_expired_withdrawal(&mut self, now: i64) {
        if let SupplyPhase::Withdrawing { expiry, .. } = self.phase
            && now > expiry as i64 + CLOCK_MARGIN_SECS
            && (self.withdrawal_ingress.is_none() || self.review_due_at(now))
        {
            self.park("withdrawal outcome unknown; inspect Lending events for its outflow id");
        }
    }

    /// Saves the current phase for review.
    pub(super) fn park(&mut self, reason: impl Into<String>) {
        if matches!(self.phase, SupplyPhase::NeedsReview { .. }) || self.expire_unsent_refill() {
            return;
        }
        let previous = std::mem::replace(&mut self.phase, SupplyPhase::Queued);
        self.phase = SupplyPhase::NeedsReview {
            reason: reason.into(),
            previous: Box::new(previous),
        };
    }
}
