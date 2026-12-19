//! Orders fresh share swaps and admits one debit at a time against the Trader ledger.
use crate::{
    accounting::trader::{self, TraderJournal},
    liquidation::share_position_adapter::ledger_of,
    persistance::{LiqMetaWrapper, LiqResultRecord, ResultStatus, WalStore},
    stages::executor::ExecutionReceipt,
};
use candid::{Nat, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use std::{
    cmp::Reverse,
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

const PAGE: usize = 100;

pub(super) struct Selection {
    journal: Arc<dyn TraderJournal>,
    trader: Principal,
    cursors: Mutex<HashMap<ResultStatus, String>>,
}

#[derive(Default)]
pub(super) struct SwapBatch {
    // Reuses a shortfall only to skip a larger request. Every admission reads again.
    limits: HashMap<Principal, Option<Nat>>,
}

impl Selection {
    pub(super) fn new(journal: Arc<dyn TraderJournal>, trader: Principal) -> Self {
        Self {
            journal,
            trader,
            cursors: Mutex::default(),
        }
    }

    pub(crate) fn needs_budget(meta: &LiqMetaWrapper) -> bool {
        meta.share_holding.is_some() && meta.receipt.request.swap_args.is_some() && !trader::committed(meta)
    }

    /// Rotates an extra page for each status so an unfunded backlog cannot hide smaller requests.
    pub(crate) async fn extend(&self, wal: &dyn WalStore, rows: &mut Vec<LiqResultRecord>) -> Result<(), String> {
        if rows.len() < PAGE {
            return Ok(());
        }
        let mut seen: HashSet<_> = rows.iter().map(|row| row.id.clone()).collect();
        for status in [ResultStatus::Enqueued, ResultStatus::FailedRetryable] {
            let after = self.cursors.lock().unwrap().get(&status).cloned();
            let page = wal
                .list_by_status_after(status, after, PAGE)
                .await
                .map_err(|e| e.to_string())?;
            let mut cursors = self.cursors.lock().unwrap();
            if page.len() == PAGE {
                cursors.insert(status, page.last().unwrap().id.clone());
            } else {
                cursors.remove(&status);
            }
            rows.extend(page.into_iter().filter(|row| seen.insert(row.id.clone())));
        }
        Ok(())
    }

    pub(crate) fn order(rows: &mut [(LiqResultRecord, LiqMetaWrapper)]) {
        rows.sort_by_cached_key(|(row, meta)| {
            if !Self::needs_budget(meta) {
                return None;
            }
            let budget = &meta.receipt.liquidation_result.as_ref()?.amounts.collateral_received;
            let ledger = ledger_of(&meta.receipt.request.collateral_asset).ok()?;
            Some((ledger, Reverse(budget.clone()), row.created_at, row.id.clone()))
        });
        let mut rank = HashMap::new();
        let mut counts = HashMap::<Principal, usize>::new();
        for (row, meta) in rows.iter() {
            if Self::needs_budget(meta)
                && let Ok(ledger) = ledger_of(&meta.receipt.request.collateral_asset)
            {
                let position = counts.entry(ledger).or_default();
                rank.insert(row.id.clone(), *position);
                *position += 1;
            }
        }
        rows.sort_by_key(|(row, _)| rank.get(&row.id).copied());
    }

    pub(super) async fn admit<A: PipelineAgent>(
        &self,
        agent: &A,
        row: &LiqResultRecord,
        receipt: &ExecutionReceipt,
        batch: &mut SwapBatch,
    ) -> Result<bool, String> {
        let ledger = ledger_of(&receipt.request.collateral_asset)?;
        let budget = &receipt
            .liquidation_result
            .as_ref()
            .ok_or("missing liquidation")?
            .amounts
            .collateral_received;
        if let Some(limit) = batch.limits.get(&ledger)
            && limit.as_ref().is_none_or(|available| available < budget)
        {
            return Ok(false);
        }
        batch.limits.insert(ledger, None);
        let funds = tokio::time::timeout(
            Duration::from_secs(10),
            trader::funds(self.journal.as_ref(), agent, self.trader, ledger),
        )
        .await
        .map_err(|_| "Trader balance timed out")?
        .map_err(|error| error.to_string())?;
        let available = funds.available();
        if available < *budget {
            batch.limits.insert(ledger, Some(available));
            return Ok(false);
        }
        batch.limits.remove(&ledger);
        self.journal
            .start_swap(row, self.trader, ledger, budget, &funds)
            .map_err(|e| e.to_string())?;
        Ok(true)
    }
}
