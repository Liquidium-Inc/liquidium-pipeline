//! Calculates spendable funds for one wallet from a fresh ledger read and outstanding journal entries.
use std::sync::Arc;

use anyhow::{Result, ensure};
use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

use crate::utils::nat_saturating_sub;

#[derive(Debug, thiserror::Error)]
pub(crate) enum WalletHold {
    #[error("Manual Trader sends require an idle wallet. Pending work: {0}")]
    TraderBusy(String),
    #[error("wallet ledger unavailable: {0}")]
    Unavailable(String),
    #[error("Wallet balance changed or has not been verified on ledger {0}")]
    Unverified(Principal),
    #[error("Main has a pending withdrawal on ledger {0}")]
    Withdrawal(Principal),
    #[error(
        "Wallet has {available} native units available on ledger {ledger}, but the transfer and fee require {required}"
    )]
    Insufficient {
        ledger: Principal,
        available: Nat,
        required: Nat,
    },
}

/// Separates the liquidator's spending from automatic deposits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wallet {
    Main(Principal),
    Resupply(Principal),
    Trader(Principal),
}

impl Wallet {
    /// Returns the source saved in a deposit request.
    pub(crate) fn deposit_source(self) -> &'static str {
        match self {
            Self::Main(_) => "Main",
            Self::Resupply(_) => "Resupply",
            Self::Trader(_) => "Trader",
        }
    }

    pub fn owner(self) -> Principal {
        match self {
            Self::Main(owner) | Self::Resupply(owner) | Self::Trader(owner) => owner,
        }
    }
}

/// Reads a consistent snapshot of outstanding claims for one account.
pub(crate) trait WalletJournal {
    fn obligations(&self, wallet: Wallet, ledger: Principal) -> Result<Obligations>;
}

impl<T: WalletJournal> WalletJournal for Arc<T> {
    fn obligations(&self, wallet: Wallet, ledger: Principal) -> Result<Obligations> {
        self.as_ref().obligations(wallet, ledger)
    }
}

/// Distinguishes two independent journals even if their identifiers coincide.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum DebitId {
    Intent(String),
    Deposit(String),
    Swap(String),
}

impl DebitId {
    pub fn id(&self) -> &str {
        match self {
            Self::Intent(id) | Self::Deposit(id) | Self::Swap(id) => id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Debit {
    pub id: DebitId,
    pub amount: Nat,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Obligations {
    pub debits: Vec<Debit>,
    pub settled: i64,
}

impl Obligations {
    pub(super) fn claimed(&self) -> Nat {
        self.debits
            .iter()
            .fold(Nat::default(), |sum, debit| sum + debit.amount.clone())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WalletFunds {
    wallet: Wallet,
    ledger: Principal,
    observed: Nat,
    journal: Obligations,
}

impl WalletFunds {
    /// Returns the raw ledger balance for the transfer's recovery evidence.
    pub(crate) fn observed(&self) -> &Nat {
        &self.observed
    }

    pub(crate) fn available(&self) -> Nat {
        nat_saturating_sub(&self.observed, &self.journal.claimed())
    }

    /// Checks that the saved intermediate payment still covers this hop alongside competing debits.
    pub(crate) fn covers_hop(&self, id: &str, amount: &Nat) -> bool {
        self.observed >= self.journal.claimed()
            && self
                .journal
                .debits
                .iter()
                .any(|debit| matches!(&debit.id, DebitId::Swap(swap) if swap == id) && debit.amount >= *amount)
    }

    /// Rechecks the balance and claims inside the transaction admitting this debit.
    pub(crate) fn check(&self, wallet: Wallet, ledger: Principal, current: &Obligations, required: &Nat) -> Result<()> {
        ensure!(
            wallet == self.wallet && ledger == self.ledger && current.settled == self.journal.settled,
            WalletHold::Unverified(ledger)
        );
        if matches!(wallet, Wallet::Trader(_)) {
            ensure!(self.unchanged(current), WalletHold::Unverified(ledger));
        }
        let available = nat_saturating_sub(&self.observed, &current.claimed()).min(self.available());
        ensure!(
            *required <= available,
            WalletHold::Insufficient {
                ledger,
                available,
                required: required.clone()
            }
        );
        Ok(())
    }

    /// Sizes a Main offer from a supplied balance without authorizing a transfer.
    pub(crate) fn preview(
        store: &impl WalletJournal,
        owner: Principal,
        ledger: Principal,
        observed: Nat,
    ) -> Result<Self> {
        let wallet = Wallet::Main(owner);
        Ok(Self {
            wallet,
            ledger,
            observed,
            journal: store.obligations(wallet, ledger)?,
        })
    }

    /// Rejects a stale Trader quote when a competing debit changed during the read.
    pub(super) fn unchanged(&self, current: &Obligations) -> bool {
        &self.journal == current
    }

    /// Reads the balance after saving the claims that must still hold at admission.
    pub(crate) async fn read<A: PipelineAgent>(
        store: &(impl WalletJournal + ?Sized),
        agent: &A,
        wallet: Wallet,
        ledger: Principal,
    ) -> Result<Self> {
        let journal = store.obligations(wallet, ledger)?;
        let observed = agent
            .call_update(&ledger, "icrc1_balance_of", Encode!(&Account::from(wallet.owner()))?)
            .await
            .map_err(WalletHold::Unavailable)?;
        Ok(Self {
            wallet,
            ledger,
            observed,
            journal,
        })
    }
}

pub(crate) async fn read_main<A: PipelineAgent>(
    store: &impl WalletJournal,
    agent: &Arc<A>,
    owner: Principal,
    ledger: Principal,
) -> Result<WalletFunds> {
    WalletFunds::read(store, agent.as_ref(), Wallet::Main(owner), ledger).await
}
