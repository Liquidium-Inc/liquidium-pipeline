//! Verifies direct payouts and combined sweeps for the watcher and manual withdrawals.
use super::SupplyOperations;
use crate::liquidation::{
    ledger_party_utils::{is_default_account, is_ledger_account},
    share_position_adapter::{PayoutQuery, ledger_of},
    withdrawal_payout::sweep::{self, Contribution},
};

impl SupplyOperations {
    pub(crate) fn payout_destination(
        &self,
        request: &crate::executors::executor::ExecutorRequest,
    ) -> candid::Principal {
        let config = &self.ctx.config;
        request.share_withdrawal_destination(config.liquidator_principal, config.trader_principal)
    }

    /// Settles every proven member of the requested payout in one journal transaction.
    pub(crate) async fn settle_withdrawal(&self, query: &PayoutQuery, block: Option<u64>) -> Result<bool, String> {
        let ledger = ledger_of(&query.token)?;
        let account = sweep::source(query.pool, query.destination);
        let mut before = match block {
            Some(index) => Some(index.checked_add(1).ok_or("invalid block")?),
            None => None,
        };
        let config = &self.ctx.config;
        let mut history = None;
        loop {
            let page = self
                .history
                .evidence_page(
                    ledger,
                    query.destination.into(),
                    before,
                    if block.is_some() { 1 } else { 100 },
                )
                .await?;
            let Some(last) = page.last() else { return Ok(false) };
            if before.is_some_and(|cursor| last.index >= cursor) {
                return Err("ledger history cursor did not advance".into());
            }
            before = Some(last.index);
            for entry in page {
                if entry.index <= query.after_index || block.is_some_and(|index| entry.index != index) {
                    return Ok(false);
                }
                let Some((payout, _)) = entry.transfer else { continue };
                if !is_default_account(&payout.to, query.destination) {
                    continue;
                }
                let parts = if is_ledger_account(&payout.from, account) {
                    if self
                        .wal
                        .payout_recorded(&config.ic_url, ledger, entry.index)
                        .map_err(|error| error.to_string())?
                    {
                        continue;
                    }
                    if history.is_none() {
                        let mut entries = Vec::new();
                        let mut cursor = Some(entry.index.checked_add(1).ok_or("invalid payout index")?);
                        loop {
                            let older = self.history.evidence_page(ledger, account, cursor, 1000).await?;
                            let Some(oldest) = older.last() else { break };
                            if cursor.is_some_and(|index| oldest.index >= index) {
                                return Err("incomplete sweep history".into());
                            }
                            cursor = Some(oldest.index);
                            entries.extend(older);
                        }
                        history = Some(entries);
                    }
                    let Some(parts) = sweep::prove(
                        query.pool,
                        query.destination,
                        &payout,
                        history.as_deref().unwrap_or_default(),
                    ) else {
                        continue;
                    };
                    if !parts.iter().any(|part| query.matches_outflow_memo(&part.input)) {
                        continue;
                    }
                    parts
                } else if is_default_account(&payout.from, query.pool)
                    && query.matches_bounds(&payout)
                    && query.matches_outflow_memo(&payout)
                {
                    let net = payout.amount.clone();
                    let fee = query.max_amount.clone() - net.clone();
                    vec![Contribution {
                        input: payout,
                        fee,
                        net,
                    }]
                } else {
                    continue;
                };
                return self
                    .wal
                    .settle_payout(
                        &config.ic_url,
                        config.lending_canister,
                        config.liquidator_principal,
                        config.trader_principal,
                        query,
                        entry.index,
                        parts,
                    )
                    .map_err(|error| error.to_string());
            }
            if block.is_some() || before == Some(0) {
                return Ok(false);
            }
        }
    }
}
