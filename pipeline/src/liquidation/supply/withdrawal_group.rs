//! Recovers expired overlapping withdrawals from distinct Lending events.
use super::{WithdrawalAttempt, ingress::outflow_for};
use crate::{
    liquidation::{
        lending_history::{Window, history},
        share_position_adapter::WithdrawAccepted,
    },
    persistance::{
        sqlite::SqliteWalStore,
        supply_records::{WithdrawalAttribution, attribution::PendingWithdrawal},
    },
};
use candid::Principal;
use ic_agent::agent::RequestStatusResponse;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::lending_bindings::ProtocolEvent;
use std::collections::HashSet;

/// Pairs equal amounts in expiry order because every signed window has the same duration.
fn pair_exact(
    pending: &[PendingWithdrawal],
    mut events: Vec<WithdrawAccepted>,
    request: &WithdrawalAttempt<'_>,
    receipt: Option<&str>,
) -> Option<Vec<WithdrawAccepted>> {
    if events.len() != pending.len() {
        return None;
    }
    events.sort_by_key(|event| event.accepted_at);
    let mut matched = Vec::with_capacity(pending.len());
    for attempt in pending {
        let index = events.iter().position(|event| {
            event.amount == attempt.amount
                && attempt.covers(event)
                && receipt.is_none_or(|id| (attempt.id == *request.id) == (event.outflow_id == id))
        })?;
        matched.push(events.remove(index));
    }
    Some(matched)
}

impl WithdrawalAttempt<'_> {
    /// Accepts an independent match when only this request could have produced the outflow.
    fn independent_match(
        &self,
        pending: &[PendingWithdrawal],
        events: &[WithdrawAccepted],
        receipt: Option<&str>,
    ) -> Option<WithdrawAccepted> {
        let request = pending.iter().find(|attempt| attempt.id == *self.id)?;
        let mut candidates = events
            .iter()
            .filter(|event| request.covers(event) && receipt.is_none_or(|id| event.outflow_id == id));
        let event = candidates.next()?;
        if candidates.next().is_some() || (receipt.is_none() && event.amount != *self.amount) {
            return None;
        }
        let mut owners = pending
            .iter()
            .filter(|attempt| attempt.covers(event) && event.amount <= attempt.amount);
        (owners.next()?.id == *self.id && owners.next().is_none()).then(|| event.clone())
    }

    fn unassigned_events(
        &self,
        wal: &SqliteWalStore,
        pending: &[PendingWithdrawal],
        records: &[ProtocolEvent],
    ) -> Result<Vec<WithdrawAccepted>, String> {
        let mut seen = HashSet::new();
        let mut events = Vec::new();
        for record in records {
            let Some(event) = outflow_for(record, self.key, self.destination) else {
                continue;
            };
            if !pending.iter().any(|attempt| attempt.covers(&event)) {
                continue;
            }
            if wal
                .withdrawal_attribution(self.id, self.key, self.destination, record.timestamp, &event.outflow_id)
                .map_err(|e| e.to_string())?
                == WithdrawalAttribution::AssignedElsewhere
            {
                continue;
            }
            if event.outflow_id.trim().is_empty() || event.amount == 0u8 || !seen.insert(event.outflow_id.clone()) {
                return Ok(Vec::new());
            }
            events.push(event);
        }
        Ok(events)
    }

    /// Requires every pending debit to be covered before assigning interchangeable outflows.
    pub(super) async fn match_group<A: PipelineAgent>(
        &self,
        wal: &SqliteWalStore,
        agent: &A,
        lending: Principal,
        window: &Window,
        receipt: Option<&str>,
    ) -> Result<Option<WithdrawAccepted>, String> {
        let pending = wal.overlapping_withdrawals(self).map_err(|e| e.to_string())?;
        let Some(request) = pending.iter().find(|attempt| attempt.id == *self.id) else {
            return Ok(None);
        };
        let mut events = self.unassigned_events(wal, &pending, &window.records)?;
        if let Some(unique) = self.independent_match(&pending, &events, receipt) {
            return Ok(Some(unique));
        }
        let first = pending[0].start();
        let last = pending[pending.len() - 1].end();
        if crate::utils::now_ts() as u64 <= last {
            return Err("waiting for overlapping withdrawal windows to close".into());
        }
        if first < request.start()
            || (window.complete && window.records.last().is_none_or(|event| event.timestamp <= last))
        {
            let extended = history(agent, lending, first, last).await?;
            if !extended.covers_call() {
                return Ok(None);
            }
            events = self.unassigned_events(wal, &pending, &extended.records)?;
        }
        let Some(matched) = pair_exact(&pending, events, self, receipt) else {
            return Ok(None);
        };
        for peer in pending.iter().filter(|peer| peer.id != *self.id) {
            match agent
                .read_ingress_status(lending, &peer.id)
                .await
                .map_err(|e| e.to_string())?
            {
                RequestStatusResponse::Unknown | RequestStatusResponse::Done => {}
                _ => return Err("waiting for another withdrawal to settle its own reply".into()),
            }
        }
        wal.bind_withdrawals(self, &pending, &matched)
            .map_err(|e| e.to_string())?;
        Ok(pending
            .iter()
            .position(|attempt| attempt.id == *self.id)
            .map(|i| matched[i].clone()))
    }
}
