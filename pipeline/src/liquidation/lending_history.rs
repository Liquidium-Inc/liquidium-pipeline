//! Reads a contiguous Lending record window before drawing conclusions about an expired call.
use candid::{Encode, Nat, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::lending_bindings::{ProtocolEvent, ProtocolEventType};

use super::supply_service::first_event_at_or_after;

pub(super) struct Window {
    pub records: Vec<ProtocolEvent>,
    pub complete: bool,
    /// Stores the next event ID only after reading an unbroken history through the replicated tip.
    tip: Option<u128>,
}

impl Window {
    /// Returns true when history reaches past expiry or ends at a verified quiet tip.
    pub fn covers_withdrawal(&self) -> bool {
        self.complete || self.tip.is_some()
    }

    /// Checks that no event landed between reading a quiet history and reading the position.
    pub async fn unchanged_tip<A: PipelineAgent>(&self, agent: &A, lending: Principal) -> Result<bool, String> {
        let Some(next) = self.tip else { return Ok(false) };
        let args = Encode!(&Nat::from(next), &1u64).map_err(|e| e.to_string())?;
        let entries: Vec<(Nat, ProtocolEvent)> = agent.call_update(&lending, "list_events", args).await?;
        Ok(entries.is_empty())
    }

    /// Returns true if an incoming credit could hide a debit to this position.
    pub fn could_mask(&self, profile: Principal, pool: Principal) -> bool {
        self.tip.is_none()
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
                tip: (contiguous && previous != 0).then_some(cursor),
                records,
            });
        }
        for (id, event) in entries {
            if id != event.id || event.timestamp == 0 || event.timestamp < previous {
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
        complete: contiguous && previous > end,
        tip: None,
    })
}
