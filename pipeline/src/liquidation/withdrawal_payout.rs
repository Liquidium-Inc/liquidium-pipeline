//! Matches withdrawal payouts without submitting or settling transfers.
use std::collections::HashMap;

use candid::{Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{
    LedgerHistoryBackend, LedgerParty, LedgerTransfer,
};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;

use super::ledger_party_utils::{has_nonzero_subaccount, is_default_account, is_ledger_account, is_owned_by};
use crate::utils::nat_saturating_sub;

#[path = "withdrawal_payout/sweep.rs"]
pub(crate) mod sweep;

const HISTORY_PAGE_SIZE: u64 = 100;
const PAYOUT_MEMO_BYTES: usize = 32;
// Allows two transfer fees and one spare when matching payouts.
const MAX_PAYOUT_FEES: u8 = 3;

/// Describes the saved outflow and the range allowed by its ledger fees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayoutQuery {
    pub token: ChainToken,
    pub pool: Principal,
    pub destination: Principal,
    pub outflow_id: String,
    pub after_index: u64,
    pub min_amount: Nat,
    pub max_amount: Nat,
}

pub(super) enum PayoutEvidence {
    Matched(LedgerTransfer),
    NotFound,
    Ambiguous,
}

impl PayoutEvidence {
    /// Returns the transfer only when it was matched to this outflow.
    pub(super) fn matched_transfer(self) -> Option<LedgerTransfer> {
        match self {
            Self::Matched(transfer) => Some(transfer),
            Self::NotFound | Self::Ambiguous => None,
        }
    }
}

impl PayoutQuery {
    /// Builds the payout bounds for an accepted withdrawal.
    pub(crate) fn for_withdrawal(
        token: ChainToken,
        pool: Principal,
        destination: Principal,
        outflow_id: String,
        after_index: u64,
        amount: &Nat,
    ) -> Self {
        let fees = token.fee() * Nat::from(MAX_PAYOUT_FEES);
        Self {
            token,
            pool,
            destination,
            outflow_id,
            after_index,
            min_amount: nat_saturating_sub(amount, &fees).max(Nat::from(1u8)),
            max_amount: amount.clone(),
        }
    }

    /// Checks the destination, ledger order, and amount common to both payout paths.
    pub(super) fn matches_bounds(&self, transfer: &LedgerTransfer) -> bool {
        transfer.index > self.after_index
            && transfer.amount >= self.min_amount
            && transfer.amount <= self.max_amount
            && is_default_account(&transfer.to, self.destination)
    }

    pub(crate) fn matches_outflow_memo(&self, transfer: &LedgerTransfer) -> bool {
        let outflow = self.outflow_id.as_bytes();
        transfer.memo.as_deref() == Some(&outflow[..outflow.len().min(PAYOUT_MEMO_BYTES)])
    }
}

/// Finds a direct payout or a sweep backed by a matching credit to the pool subaccount.
pub(super) async fn find_payout(
    history: &dyn LedgerHistoryBackend,
    ledger: Principal,
    query: &PayoutQuery,
) -> Result<PayoutEvidence, String> {
    let transfers = history
        .recent_transfers(ledger, query.destination.into(), HISTORY_PAGE_SIZE)
        .await?;
    let mut matched = None;
    let mut ambiguous = false;
    let mut subaccounts = HashMap::new();
    for payout in transfers {
        if !query.matches_bounds(&payout) || !is_owned_by(&payout.from, query.pool) {
            continue;
        }
        let proven = if query.matches_outflow_memo(&payout) {
            true
        } else if let LedgerParty::Account(source) = &payout.from
            && has_nonzero_subaccount(&payout.from)
        {
            if let std::collections::hash_map::Entry::Vacant(entry) = subaccounts.entry(*source) {
                entry.insert(history.recent_transfers(ledger, *source, HISTORY_PAGE_SIZE).await?);
            }
            matches_sweep(query, &payout, *source, &subaccounts[source])
        } else {
            false
        };
        if proven {
            if matched.replace(payout).is_some() {
                return Ok(PayoutEvidence::Ambiguous);
            }
        } else {
            ambiguous = true;
        }
    }
    Ok(match matched {
        Some(payout) => PayoutEvidence::Matched(payout),
        None if ambiguous => PayoutEvidence::Ambiguous,
        None => PayoutEvidence::NotFound,
    })
}

/// Checks that the preceding subaccount transfer funded exactly this sweep and fee.
fn matches_sweep(query: &PayoutQuery, payout: &LedgerTransfer, source: Account, transfers: &[LedgerTransfer]) -> bool {
    let credit = transfers
        .iter()
        .filter(|entry| entry.index < payout.index)
        .max_by_key(|entry| entry.index);
    credit.is_some_and(|credit| {
        credit.index > query.after_index
            && is_default_account(&credit.from, query.pool)
            && is_ledger_account(&credit.to, source)
            && query.matches_outflow_memo(credit)
            && credit.amount == payout.amount.clone() + query.token.fee()
    })
}

#[cfg(test)]
#[path = "withdrawal_payout/tests/mod.rs"]
mod tests;
