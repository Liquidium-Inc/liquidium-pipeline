//! Orders swaps by available Trader funds and commits each route after quoting.
use crate::{
    accounting::{
        trader::{self, AdmissionError, Shortfall, TraderJournal},
        wallet::WalletHold,
    },
    finalizers::finalizer::FinalizerError,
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

pub(super) enum Admission {
    Affordable,
    Waiting,
    Parked(String),
}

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

/// Defers capacity races without spending the retry budget for journal failures.
fn admission_error(error: anyhow::Error) -> FinalizerError {
    match error.downcast_ref::<AdmissionError>() {
        Some(AdmissionError::Invalid(reason)) => FinalizerError::InvalidRoute(reason.clone()),
        Some(AdmissionError::Changed) => FinalizerError::TraderUnavailable(error.to_string()),
        None if error.is::<WalletHold>() => FinalizerError::TraderUnavailable(error.to_string()),
        None => FinalizerError::RoutePersistence(error.to_string()),
    }
}

impl Selection {
    pub(super) fn new(journal: Arc<dyn TraderJournal>, trader: Principal) -> Self {
        Self {
            journal,
            trader,
            cursors: Mutex::default(),
        }
    }

    /// Skips a planned swap when a settled share holding produced no tokens to sell.
    pub(crate) fn requires_swap(meta: &LiqMetaWrapper) -> bool {
        let settled_without_tokens = meta.share_holding.as_ref().is_some_and(|holding| {
            holding.released_at.is_some()
                && holding.open.is_none()
                && holding.remaining() == 0u8
                && holding.net_withdrawals() == 0u8
                && holding.withdrawals_cover_debit()
        });
        meta.receipt.request.swap_args.is_some() && (!settled_without_tokens || trader::committed(meta))
    }

    pub(crate) fn needs_budget(meta: &LiqMetaWrapper) -> bool {
        Self::requires_swap(meta) && !trader::committed(meta)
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

    fn shortfall(
        &self,
        row: &LiqResultRecord,
        receipt: &ExecutionReceipt,
        meta: &LiqMetaWrapper,
        missing: Nat,
        now: i64,
    ) -> Result<Admission, FinalizerError> {
        match meta.shortfall_since {
            None => self
                .journal
                .shortfall(row, Shortfall::Waiting(now))
                .map_err(admission_error)?,
            Some(since) if now.saturating_sub(since) >= 1800 => {
                let amount = liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount::from_raw(
                    receipt.request.collateral_asset.clone(),
                    missing,
                );
                let evidence = if let Some(holding) = &meta.share_holding {
                    let ids = holding
                        .withdrawals
                        .iter()
                        .map(|slice| slice.outflow_id.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("Pool {} outflows [{ids}]", holding.pool)
                } else {
                    let tx = receipt
                        .liquidation_result
                        .as_ref()
                        .and_then(|result| result.collateral_tx.tx_id.as_deref())
                        .unwrap_or("unknown");
                    format!("Pool {} transfer {tx}", receipt.request.liquidation.collateral_pool_id)
                };
                let details = format!(
                    "Liquidation {} still needs {} in Trader {} after 30 minutes. {evidence}. Check delivery before releasing this swap.",
                    row.id,
                    amount.formatted(),
                    self.trader
                );
                self.journal
                    .shortfall(row, Shortfall::Park(details.clone()))
                    .map_err(admission_error)?;
                return Ok(Admission::Parked(details));
            }
            Some(_) => {}
        }
        Ok(Admission::Waiting)
    }

    pub(super) async fn preflight<A: PipelineAgent>(
        &self,
        agent: &A,
        row: &LiqResultRecord,
        receipt: &ExecutionReceipt,
        meta: &LiqMetaWrapper,
        batch: &mut SwapBatch,
    ) -> Result<Admission, FinalizerError> {
        trader::check_receiver(meta, self.trader).map_err(admission_error)?;
        let ledger = ledger_of(&receipt.request.collateral_asset).map_err(FinalizerError::InvalidRoute)?;
        let budget = &receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| FinalizerError::InvalidRoute("missing liquidation".into()))?
            .amounts
            .collateral_received;
        let now = crate::utils::now_ts();
        let expired = meta
            .shortfall_since
            .is_some_and(|since| now.saturating_sub(since) >= 1800);
        match batch.limits.get(&ledger) {
            Some(None) => return Ok(Admission::Waiting),
            Some(Some(available)) if available < budget && !expired => {
                return self.shortfall(row, receipt, meta, budget.clone() - available.clone(), now);
            }
            _ => {}
        }
        batch.limits.insert(ledger, None);
        let funds = self.funds(agent, ledger).await?;
        let available = funds.available();
        if available < *budget {
            batch.limits.insert(ledger, Some(available.clone()));
            return self.shortfall(row, receipt, meta, budget.clone() - available, now);
        }
        batch.limits.remove(&ledger);
        Ok(Admission::Affordable)
    }

    pub(super) async fn funds<A: PipelineAgent>(
        &self,
        agent: &A,
        ledger: Principal,
    ) -> Result<crate::accounting::wallet::WalletFunds, FinalizerError> {
        tokio::time::timeout(
            Duration::from_secs(10),
            trader::funds(self.journal.as_ref(), agent, self.trader, ledger),
        )
        .await
        .map_err(|_| FinalizerError::TraderUnavailable("Trader balance timed out".into()))?
        .map_err(admission_error)
    }

    pub(super) async fn commit<A: PipelineAgent>(
        &self,
        agent: &A,
        row: &mut LiqResultRecord,
        plan: &LiqMetaWrapper,
    ) -> Result<Admission, FinalizerError> {
        let ledger = ledger_of(&plan.receipt.request.collateral_asset).map_err(FinalizerError::InvalidRoute)?;
        let funds = self.funds(agent, ledger).await?;
        let budget = &plan
            .receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| FinalizerError::InvalidRoute("missing liquidation".into()))?
            .amounts
            .collateral_received;
        let available = funds.available();
        if available < *budget {
            let previous = crate::wal::decode_receipt_wrapper(row)
                .map_err(FinalizerError::InvalidRoute)?
                .ok_or_else(|| FinalizerError::InvalidRoute("missing swap receipt".into()))?;
            return self.shortfall(
                row,
                &plan.receipt,
                &previous,
                budget.clone() - available,
                crate::utils::now_ts(),
            );
        }
        self.journal
            .commit_swap(row, plan, self.trader, &funds)
            .map_err(admission_error)?;
        Ok(Admission::Affordable)
    }
}
