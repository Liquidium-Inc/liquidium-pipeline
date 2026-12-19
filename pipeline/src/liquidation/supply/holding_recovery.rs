//! Recovers liquidation holding scope from Lending when the journal metadata is unreadable.
use super::{SupplyOperations, deposit_credit::first_event_at_or_after};
use crate::{liquidation::lending_queries::get_liquidation, persistance::supply_records::HoldingScope};
use std::time::Duration;

const LOOKUP_TIMEOUT: Duration = Duration::from_secs(8);
const EVENT_PAGES_PER_LOOKUP: usize = 4;
const EVENT_PAGE_SIZE: u64 = 1_000;

impl SupplyOperations {
    /// Attributes the original share count only before the holding has been partially withdrawn.
    pub(crate) async fn attribute_shares(
        &self,
        id: u128,
        timestamp: u64,
        holding: &mut crate::persistance::ShareHolding,
    ) -> Result<(), String> {
        let lending = self.ctx.config.lending_canister;
        let Some(cursor) = holding.share_event_cursor else {
            holding.share_event_cursor = Some(self.first_verified_event(lending, timestamp).await?);
            return Ok(());
        };
        let page = self.lending_event_page(lending, cursor, EVENT_PAGE_SIZE).await?;
        for event in page {
            if let Some(credit) = event.share_credit
                && credit.id == id
                && credit.profile == holding.profile
                && credit.pool == holding.pool
                && credit.native == holding.seized
                && credit.shares != 0u8
            {
                holding.earmarked_shares = Some(credit.shares);
                return Ok(());
            }
            holding.share_event_cursor = Some(event.id.checked_add(1).ok_or("event id overflow")?);
        }
        Ok(())
    }

    /// Rechecks one row at a time outside liquidation intake.
    pub(crate) async fn recover_holding_scope(&self, cursor: &mut i64) -> anyhow::Result<()> {
        crate::liquidation::intent_recovery::bounded(LOOKUP_TIMEOUT, self.recover_one_scope(cursor)).await?
    }

    async fn recover_one_scope(&self, cursor: &mut i64) -> anyhow::Result<()> {
        let Some(row) = self.wal.unscoped_holding_after(*cursor)? else {
            *cursor = 0;
            return Ok(());
        };
        *cursor = row.cursor;
        let id = row.liq_id.parse::<u128>()?;
        if let Some(scope) = self.lookup_holding_scope(id).await.map_err(anyhow::Error::msg)? {
            self.wal.record_holding_scope(&row.liq_id, scope)?;
            tracing::info!(liquidation_id = %row.liq_id, ?scope, "Recovered liquidation holding scope");
        }
        Ok(())
    }

    async fn lookup_holding_scope(&self, id: u128) -> Result<Option<HoldingScope>, String> {
        let lending = self.ctx.config.lending_canister;
        let liquidation = get_liquidation(self.ctx.agent.as_ref(), &lending, id).await?;
        if liquidation.id != id {
            return Err("Lending returned a different liquidation ID".into());
        }
        let mut cursor = first_event_at_or_after(|start| async move {
            let page = self.event_hints(lending, start, 1).await?;
            Ok(page.first().and_then(|event| {
                event
                    .timestamp
                    .filter(|timestamp| *timestamp < liquidation.timestamp)
                    .map(|_| event.id)
            }))
        })
        .await?;
        for _ in 0..EVENT_PAGES_PER_LOOKUP {
            let page = self.event_hints(lending, cursor, EVENT_PAGE_SIZE).await?;
            for event in &page {
                if let Some((event_id, _)) = event.liquidation_scope
                    && event_id == id
                {
                    let verified = self.lending_event_page(lending, event.id, 1).await?;
                    return Ok(verified
                        .first()
                        .and_then(|record| record.liquidation_scope)
                        .filter(|(verified_id, _)| *verified_id == id)
                        .map(|(_, scope)| scope));
                }
            }
            let Some(last) = page.last() else { break };
            cursor = last.id.checked_add(1).ok_or("Lending event id overflow")?;
        }
        Ok(None)
    }
}
