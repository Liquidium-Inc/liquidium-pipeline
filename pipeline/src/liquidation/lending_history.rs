//! Reads a contiguous Lending record window before drawing conclusions about an expired call.
use candid::{Encode, Nat, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::lending_bindings::{ProtocolEvent, ProtocolEventType};

use super::supply_service::first_event_at_or_after;

pub(super) struct Window {
    pub records: Vec<ProtocolEvent>,
    pub complete: bool,
}

impl Window {
    /// Returns true if an incoming credit could hide a debit to this position.
    pub fn could_mask(&self, profile: Principal, pool: Principal) -> bool {
        !self.complete
            || self.records.iter().any(|event| match &event.event_type {
                ProtocolEventType::DepositConfirmed { pool: target, details } => {
                    *target == pool && details.receiver == profile
                }
                ProtocolEventType::LiquidationSharesCredited { pool: target, .. } => {
                    *target == pool && event.user == profile
                }
                _ => false,
            })
    }
}

/// Finds both time boundaries and rejects holes, missing timestamps and a truncated tail.
pub(super) async fn history<A: PipelineAgent>(
    agent: &A,
    lending: Principal,
    start: u64,
    end: u64,
) -> Result<Window, String> {
    let probe = |id: u128| async move {
        let args = Encode!(&Nat::from(id), &1u64).map_err(|e| e.to_string())?;
        let entries: Vec<(Nat, ProtocolEvent)> = agent.call_query(&lending, "list_events", args).await?;
        Ok(entries
            .first()
            .and_then(|(id, event)| (event.timestamp < start).then(|| u128::try_from(&id.0).ok()).flatten()))
    };
    let mut cursor = first_event_at_or_after(probe).await?.saturating_sub(1);
    let mut contiguous = true;
    let mut previous = 0;
    let mut records = Vec::new();
    for _ in 0..4 {
        let args = Encode!(&Nat::from(cursor), &1000u64).map_err(|e| e.to_string())?;
        let entries: Vec<(Nat, ProtocolEvent)> = agent.call_update(&lending, "list_events", args).await?;
        if entries.is_empty() {
            return Ok(Window {
                complete: contiguous && previous > end && !records.is_empty(),
                records,
            });
        }
        for (id, event) in entries {
            if id != event.id || event.timestamp < previous {
                return Err("inconsistent Lending history".into());
            }
            contiguous &= id == Nat::from(cursor) && (previous != 0 || event.timestamp < start);
            previous = event.timestamp;
            cursor = u128::try_from(&id.0)
                .ok()
                .and_then(|id| id.checked_add(1))
                .ok_or("invalid event ID")?;
            if previous >= start {
                records.push(event)
            }
        }
    }
    Ok(Window {
        records,
        complete: false,
    })
}
