//! Calculates spendable Main funds from a fresh ledger read and outstanding journal entries.
use std::sync::Arc;

use anyhow::{Result, ensure};
use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use serde::{Deserialize, Serialize};

use super::Incoming;
use crate::utils::nat_saturating_sub;

#[derive(Debug, thiserror::Error)]
pub(crate) enum MainWalletHold {
    #[error("Main balance changed or has not been verified on ledger {0}")]
    Unverified(Principal),
    #[error("Main has a pending withdrawal on ledger {0}")]
    Withdrawal(Principal),
    #[error(
        "Main has {available} native units available on ledger {ledger} after resupply reservations, but the withdrawal and fee require {required}"
    )]
    Insufficient {
        ledger: Principal,
        available: Nat,
        required: Nat,
    },
}

/// Reads a consistent snapshot of outstanding claims for one account.
pub(crate) trait MainJournal {
    fn obligations(&self, owner: Principal, ledger: Principal) -> Result<Obligations>;
}

impl<T: MainJournal> MainJournal for Arc<T> {
    fn obligations(&self, owner: Principal, ledger: Principal) -> Result<Obligations> {
        self.as_ref().obligations(owner, ledger)
    }
}

/// Distinguishes two independent journals even if their identifiers coincide.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub(crate) enum DebitId {
    Intent(String),
    Deposit(String),
}

impl DebitId {
    pub fn id(&self) -> &str {
        match self {
            Self::Intent(id) | Self::Deposit(id) => id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DebitRead {
    pub balance: Nat,
    pub settled: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Debit {
    pub id: DebitId,
    pub amount: Nat,
    pub before: Option<DebitRead>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Obligations {
    pub debits: Vec<Debit>,
    pub reserved: Nat,
    pub incoming: Incoming,
    pub settled: i64,
}

impl Obligations {
    pub(super) fn claimed(&self) -> Nat {
        self.debits
            .iter()
            .fold(Nat::default(), |sum, debit| sum + debit.amount.clone())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Spend<'a> {
    Free,
    Refill(&'a Nat),
}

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

    pub(crate) fn debit_read(&self) -> DebitRead {
        DebitRead {
            balance: self.observed.clone(),
            settled: self.journal.settled,
        }
    }

    pub(crate) fn available(&self) -> Nat {
        self.remaining(&self.journal, Spend::Free)
    }

    pub(crate) fn available_for_refill(&self, proceeds: &Nat) -> Nat {
        self.remaining(&self.journal, Spend::Refill(proceeds))
    }

    fn remaining(&self, journal: &Obligations, spend: Spend<'_>) -> Nat {
        let claimed = journal.claimed();
        match spend {
            Spend::Free => {
                let free = journal.incoming.before_debits(&self.observed, &journal.reserved);
                nat_saturating_sub(&free, &claimed)
            }
            Spend::Refill(proceeds) => {
                let own = proceeds.clone().min(journal.reserved.clone());
                let other = journal.reserved.clone() - own.clone();
                own.min(nat_saturating_sub(&self.observed, &(other + claimed)))
            }
        }
    }

    /// Rechecks the balance and claims inside the transaction admitting this debit.
    pub(crate) fn check(
        &self,
        owner: Principal,
        ledger: Principal,
        current: &Obligations,
        spend: Spend<'_>,
        required: &Nat,
    ) -> Result<()> {
        let same_claims = current.debits == self.journal.debits;
        ensure!(
            owner == self.owner
                && ledger == self.ledger
                && current.reserved == self.journal.reserved
                && current.settled == self.journal.settled
                && current.incoming == self.journal.incoming
                && (same_claims || matches!(spend, Spend::Free)),
            MainWalletHold::Unverified(ledger)
        );
        let available = if same_claims {
            self.remaining(current, spend)
        } else {
            self.remaining(current, spend).min(self.available())
        };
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
    pub(crate) fn preview(
        store: &impl MainJournal,
        owner: Principal,
        ledger: Principal,
        observed: Nat,
    ) -> Result<Self> {
        Ok(Self {
            owner,
            ledger,
            observed,
            journal: store.obligations(owner, ledger)?,
        })
    }
}

pub(crate) async fn read_main<A: PipelineAgent>(
    store: &impl MainJournal,
    agent: &Arc<A>,
    owner: Principal,
    ledger: Principal,
) -> Result<MainFunds> {
    let journal = store.obligations(owner, ledger)?;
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
