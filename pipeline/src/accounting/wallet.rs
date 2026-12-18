//! Calculates spendable Main funds from a fresh ledger read and outstanding journal entries.
use std::sync::Arc;

use anyhow::{Result, ensure};
use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

use crate::{
    persistance::{
        main_transfers::{MainWalletHold, Obligations},
        sqlite::SqliteWalStore,
    },
    utils::nat_saturating_sub,
};

#[derive(Debug, Clone)]
pub(crate) struct MainFunds {
    owner: Principal,
    ledger: Principal,
    observed: Nat,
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
        let free = journal.incoming.before_debits(&self.observed, &journal.reserved);
        let held = journal
            .debits
            .iter()
            .fold(Nat::default(), |sum, (_, amount)| sum + amount.clone());
        nat_saturating_sub(&free, &held)
    }

    /// Returns only this refill's share of Main after covering other claims.
    pub(crate) fn available_for_refill(&self, proceeds: &Nat) -> Nat {
        let own = proceeds.clone().min(self.journal.reserved.clone());
        let other = self.journal.reserved.clone() - own.clone();
        let held = self
            .journal
            .debits
            .iter()
            .fold(other, |sum, (_, amount)| sum + amount.clone());
        let remaining = nat_saturating_sub(&self.observed, &held);
        own.min(remaining)
    }

    pub(crate) fn check_refill(
        &self,
        owner: Principal,
        ledger: Principal,
        current: &Obligations,
        proceeds: &Nat,
        required: &Nat,
    ) -> Result<()> {
        ensure!(
            owner == self.owner && ledger == self.ledger && current == &self.journal,
            MainWalletHold::Unverified(ledger)
        );
        let available = self.available_for_refill(proceeds);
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
                && current.reserved == self.journal.reserved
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

    /// Applies the same journal rules to strategy previews and live admission.
    pub(crate) fn preview(store: &SqliteWalStore, owner: Principal, ledger: Principal, observed: Nat) -> Result<Self> {
        Ok(Self {
            owner,
            ledger,
            observed,
            journal: store.main_obligations(owner, ledger)?,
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
    let observed = balance(agent.as_ref(), owner, ledger).await?;
    Ok(MainFunds {
        owner,
        ledger,
        observed,
        journal,
    })
}

pub(super) async fn balance<A: PipelineAgent>(agent: &A, owner: Principal, ledger: Principal) -> Result<Nat> {
    agent
        .call_update(&ledger, "icrc1_balance_of", Encode!(&Account::from(owner))?)
        .await
        .map_err(anyhow::Error::msg)
}
