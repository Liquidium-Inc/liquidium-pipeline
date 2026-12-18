//! Calculates spendable Main funds from a fresh ledger read and outstanding journal entries.
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::{AccountEntry, IndexLedgerHistory, OtherMovement},
    pipeline_agent::PipelineAgent,
};

use crate::{
    liquidation::ledger_party_utils::is_default_account,
    persistance::{
        main_transfers::{MainWalletHold, Obligations},
        resupply::PendingCredit,
        sqlite::SqliteWalStore,
    },
    utils::nat_saturating_sub,
};

#[derive(Debug, Clone)]
pub(crate) struct MainFunds {
    owner: Principal,
    ledger: Principal,
    observed: Nat,
    unverified: Nat,
    journal: Obligations,
}

impl MainFunds {
    /// Returns the raw ledger balance for the transfer's recovery evidence.
    pub(crate) fn observed(&self) -> &Nat {
        &self.observed
    }

    pub(crate) fn available(&self) -> Nat {
        self.remaining(&self.journal)
    }

    fn remaining(&self, journal: &Obligations) -> Nat {
        let held = journal.debits.iter().fold(
            journal.reserved.clone() + self.unverified.clone(),
            |sum, (_, amount)| sum + amount.clone(),
        );
        nat_saturating_sub(&self.observed, &held)
    }

    /// Rechecks competing reservations inside the transaction that admits this debit.
    pub(crate) fn check(
        &self,
        owner: Principal,
        ledger: Principal,
        current: &Obligations,
        required: &Nat,
    ) -> Result<()> {
        ensure!(
            owner == self.owner
                && ledger == self.ledger
                && current.settled == self.journal.settled
                && current.incoming == self.journal.incoming,
            MainWalletHold::Unverified(ledger)
        );
        let available = self.remaining(current).min(self.available());
        ensure!(
            *required <= available,
            MainWalletHold::Insufficient {
                ledger,
                available,
                required: required.clone()
            }
        );
        Ok(())
    }

    /// Uses the entire observed balance as the upper bound when a preview cannot verify incoming transfers.
    pub(crate) fn preview(store: &SqliteWalStore, owner: Principal, ledger: Principal, observed: Nat) -> Result<Self> {
        let journal = store.main_obligations(owner, ledger)?;
        let unverified = match &journal.incoming {
            PendingCredit::Bounded(amount) => amount.clone(),
            PendingCredit::UnknownSince(_) => observed.clone(),
        };
        Ok(Self {
            owner,
            ledger,
            observed,
            unverified,
            journal,
        })
    }
}

pub(crate) async fn read_main<A: PipelineAgent>(
    store: &SqliteWalStore,
    agent: &Arc<A>,
    owner: Principal,
    ledger: Principal,
) -> Result<MainFunds> {
    let journal = store.main_obligations(owner, ledger)?;
    let observed: Nat = agent
        .call_update(&ledger, "icrc1_balance_of", Encode!(&Account::from(owner))?)
        .await
        .map_err(anyhow::Error::msg)?;
    let unverified = match &journal.incoming {
        PendingCredit::Bounded(amount) => amount.clone(),
        PendingCredit::UnknownSince(start) => unmatched_credits(store, agent, owner, ledger, *start).await?,
    };
    Ok(MainFunds {
        owner,
        ledger,
        observed,
        unverified,
        journal,
    })
}

/// Limits history reads to the outstanding swap window and requires the index to cover the balance read.
async fn unmatched_credits<A: PipelineAgent>(
    store: &SqliteWalStore,
    agent: &Arc<A>,
    owner: Principal,
    ledger: Principal,
    start: i64,
) -> Result<Nat> {
    let history = IndexLedgerHistory::new(agent.clone());
    let since = start.saturating_sub(120).max(0);
    let entries = history
        .verified_entries_since(ledger, owner.into(), (since as u64).saturating_mul(1_000_000_000))
        .await
        .map_err(anyhow::Error::msg)
        .context(MainWalletHold::Unverified(ledger))?;
    unverified_amount(store, owner, ledger, since, entries)
}

/// Counts each incoming block once, including mints from a return bridge.
pub(crate) fn unverified_amount(
    store: &SqliteWalStore,
    owner: Principal,
    ledger: Principal,
    since: i64,
    entries: Vec<AccountEntry>,
) -> Result<Nat> {
    let matched = store.refill_credits_since(owner, ledger, since)?;
    let mut pending = Nat::default();
    for entry in entries {
        let amount = match (entry.transfer, entry.other) {
            (Some((tx, _)), None) if tx.index == entry.index => {
                if !is_default_account(&tx.to, owner) || is_default_account(&tx.from, owner) {
                    continue;
                }
                if tx.memo.as_deref() == Some(b"liquidium-topup")
                    && store.verified_topup(ledger, tx.index, &tx.amount)?
                {
                    continue;
                }
                tx.amount
            }
            (None, Some(OtherMovement::Credit(to, amount))) if is_default_account(&to, owner) => amount,
            (None, Some(OtherMovement::Debit(..))) => continue,
            _ => return Err(MainWalletHold::Unverified(ledger).into()),
        };
        pending += matched.unmatched(entry.index, amount);
    }
    Ok(pending)
}
