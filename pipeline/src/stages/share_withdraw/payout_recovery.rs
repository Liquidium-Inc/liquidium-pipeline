//! Nudges delayed pool sweeps without confirming delivery or resubmitting withdrawals.
use crate::{
    liquidation::supply_adapter::check_subaccount,
    persistance::{
        WithdrawalNetwork,
        sqlite::SqliteWalStore,
        supply_records::recovery::{CheckResult, DueCheck},
    },
    watchdog::{Watchdog, WatchdogEvent},
};
use candid::Principal;
use futures::{FutureExt, StreamExt, stream};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use std::{panic::AssertUnwindSafe, time::Duration};

async fn check<A: PipelineAgent>(agent: &A, due: &DueCheck) -> Result<(), String> {
    let pool = Principal::from_text(&due.pool).map_err(|e| e.to_string())?;
    let owner = Principal::from_text(&due.destination).map_err(|e| e.to_string())?;
    let mut account = [0; 32];
    account[0] = 5;
    let principal = owner.as_slice();
    account[2] = principal.len() as u8;
    account[3..3 + principal.len()].copy_from_slice(principal);
    check_subaccount(agent, pool, &account).await
}

pub(crate) async fn tick<A: PipelineAgent>(
    wal: &SqliteWalStore,
    agent: &A,
    network: &WithdrawalNetwork,
    watchdog: &dyn Watchdog,
    now: i64,
) -> anyhow::Result<()> {
    let mut checks = stream::iter(wal.due_checks(network, now)?)
        .map(|due| async move {
            let attempt = AssertUnwindSafe(check(agent, &due)).catch_unwind();
            let error = match tokio::time::timeout(Duration::from_secs(10), attempt).await {
                Ok(Ok(reply)) => reply.err(),
                Ok(Err(_)) => Some("pool check panicked".into()),
                Err(_) => Some("pool check timed out".into()),
            };
            (due, error)
        })
        .buffer_unordered(8);
    let mut alerts = Vec::new();
    while let Some((due, error)) = checks.next().await {
        let result = if error.is_none() {
            CheckResult::Done
        } else {
            [300, 900, 1800]
                .into_iter()
                .map(|delay| due.accepted_at.saturating_add(delay))
                .find(|at| *at > now)
                .map_or(CheckResult::Failed, CheckResult::Retry)
        };
        let saved = match wal.finish_check(&due, &result) {
            Ok(saved) => saved,
            Err(error) => {
                tracing::warn!(request_id = %due.request_id, %error, "Could not save payout check");
                continue;
            }
        };
        if saved && matches!(result, CheckResult::Failed) {
            let details = format!(
                "Pool {} outflow {} for {} failed its last subaccount check. Delivery is unverified. {}",
                due.pool,
                due.outflow_id,
                due.destination,
                error.unwrap_or_default()
            );
            tracing::warn!(request_id = %due.request_id, "{details}");
            alerts.push(WatchdogEvent::OperatorRequired {
                execution_id: due.request_id,
                venue: "lending pool".into(),
                pending_step: "payout check".into(),
                owner: due.destination,
                details,
            });
        }
    }
    stream::iter(alerts)
        .for_each_concurrent(8, |event| watchdog.notify(event))
        .await;
    Ok(())
}
