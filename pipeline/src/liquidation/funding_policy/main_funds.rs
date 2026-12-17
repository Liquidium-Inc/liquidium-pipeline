//! Calculates spendable Main funds from a fresh ledger read and outstanding journal entries.
use std::sync::Arc;
use anyhow::{Result, ensure};
use candid::{CandidType, Encode, Nat, Principal};
use serde::Deserialize;
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{backend::ledger_history_backend::IndexLedgerHistory, pipeline_agent::PipelineAgent};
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
    #[derive(CandidType, Deserialize)]
    struct Tip {
        log_length: Nat,
    }
    #[derive(CandidType)]
    struct Range {
        start: Nat,
        length: Nat,
    }
    #[derive(CandidType, Deserialize)]
    struct IndexStatus {
        num_blocks_synced: Nat,
    }
    let history = IndexLedgerHistory::new(agent.clone());
    let index = history.index_of(ledger).await.map_err(anyhow::Error::msg)?;
    let ranges = vec![Range {
        start: Nat::default(),
        length: Nat::default(),
    }];
    let tip: Tip = agent
        .call_update(&ledger, "icrc3_get_blocks", Encode!(&ranges)?)
        .await
        .map_err(anyhow::Error::msg)?;
    let status: IndexStatus = agent
        .call_query(&index, "status", Encode!()?)
        .await
        .map_err(anyhow::Error::msg)?;
    ensure!(
        status.num_blocks_synced >= tip.log_length,
        MainWalletHold::Unverified(ledger)
    );
    let since = (start.saturating_sub(120).max(0) as u64).saturating_mul(1_000_000_000);
    let mut before = None;
    let mut pending = Nat::default();
    for _ in 0..10 {
        let page = history
            .evidence_page(ledger, owner.into(), before, 100)
            .await
            .map_err(anyhow::Error::msg)?;
        if page.is_empty() {
            return Ok(pending);
        }
        for entry in page {
            ensure!(
                before.is_none_or(|cursor| entry.index < cursor),
                MainWalletHold::Unverified(ledger)
            );
            before = Some(entry.index);
            if entry.debit_only {
                continue;
            }
            let (tx, _) = entry.transfer.ok_or(MainWalletHold::Unverified(ledger))?;
            if tx.timestamp_nanos.ok_or(MainWalletHold::Unverified(ledger))? < since {
                return Ok(pending);
            }
            if is_default_account(&tx.to, owner)
                && !is_default_account(&tx.from, owner)
                && !(tx.memo.as_deref() == Some(b"liquidium-topup")
                    && store.verified_topup(ledger, tx.index, &tx.amount)?)
            {
                pending += tx.amount;
            }
        }
    }
    Err(MainWalletHold::Unverified(ledger).into())
}
