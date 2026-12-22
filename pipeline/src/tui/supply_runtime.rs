//! Runs manual pool operations locally, or forwards them while the daemon owns the database.
use crate::{
    context::PipelineContext,
    control_plane::{SupplyBackend, SupplyRoute, daemon_supply_history, run_supply_command, supply_route},
    liquidation::supply_service::{
        SupplyCommand, SupplyError, SupplyOperation, SupplyOperations, SupplyPhase, SupplyRequest,
    },
    outbound::main_wallet,
    persistance::{WithdrawalNetwork, sqlite::SqliteWalStore},
    watchdog::{Watchdog, balance_monitor::DEFAULT_LOW_BALANCE_ALERT_COOLDOWN, slack_watchdog_from_env},
};
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};

use super::events::UiEvent;

#[derive(Debug, Default, PartialEq, Eq)]
enum LocalWork {
    #[default]
    Idle,
    Wallet,
    Supply,
}

/// Pins the session to the first journal, including when a selected daemon is temporarily down.
pub(super) async fn initialize(ctx: &PipelineContext, socket: &Path) -> Result<SupplyBackend, SupplyError> {
    match supply_route(socket, Path::new(&ctx.config.db_path)).await? {
        SupplyRoute::Standalone(_lease) => {
            SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
            Ok(SupplyBackend::Standalone)
        }
        SupplyRoute::LocalBusy => Ok(SupplyBackend::Standalone),
        SupplyRoute::Daemon => Ok(SupplyBackend::Daemon),
    }
}

/// Journals the request locally or sends the same id to the daemon without retrying an uncertain reply.
pub(super) async fn submit(
    ctx: Arc<PipelineContext>,
    socket: &Path,
    backend: SupplyBackend,
    request: SupplyRequest,
) -> Result<SupplyOperation, SupplyError> {
    run_supply_command(
        socket,
        Some(backend),
        SupplyCommand::Submit {
            request,
            owner: ctx.config.liquidator_principal,
            lending_canister: ctx.config.lending_canister,
            ic_url: ctx.config.ic_url.clone(),
        },
        std::future::ready(Ok(ctx)),
    )
    .await
}

/// Polls daemon supply history independently of the local execution journal.
pub(super) async fn poll_history(
    ctx: Arc<PipelineContext>,
    socket: PathBuf,
    backend: SupplyBackend,
    ui_tx: mpsc::UnboundedSender<UiEvent>,
    stop: Arc<AtomicBool>,
    tracked: watch::Receiver<Vec<String>>,
) {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let alerts =
        (backend == SupplyBackend::Standalone).then(|| slack_watchdog_from_env(DEFAULT_LOW_BALANCE_ALERT_COOLDOWN));
    let network = WithdrawalNetwork::from_config(&ctx.config);
    let mut local_store = None;
    let mut cursor = 0;
    let mut next_wallet_check = Instant::now();
    loop {
        interval.tick().await;
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let started_at = Instant::now();
        let ids = tracked.borrow().clone();
        let mut check_due = false;
        let mut work = LocalWork::Idle;
        let result = match backend {
            SupplyBackend::Daemon => match daemon_supply_history(&socket, &ids).await {
                Ok(Some(operations)) => Ok(operations),
                Ok(None) => Err(format!("daemon unavailable at {}", socket.display())),
                Err(error) => Err(error.to_string()),
            },
            SupplyBackend::Standalone => {
                let check_wallet = started_at >= next_wallet_check;
                if check_wallet {
                    next_wallet_check = started_at + Duration::from_secs(main_wallet::RECOVERY_DELAY_SECS as u64);
                }
                local_history(
                    &ctx.config.db_path,
                    &mut local_store,
                    ids,
                    check_wallet,
                    network.clone(),
                )
                .await
                .map(|(operations, pending, due)| {
                    check_due = due;
                    work = pending;
                    operations
                })
            }
        };
        if ui_tx.send(UiEvent::SupplyHistory { started_at, result }).is_err() {
            break;
        }
        let due_alerts = alerts.as_deref().filter(|_| check_due);
        if (work != LocalWork::Idle || due_alerts.is_some())
            && let Err(error) = advance(ctx.clone(), &socket, &mut cursor, work, due_alerts).await
        {
            tracing::warn!("manual supply step failed: {error}");
        }
    }
}

async fn local_history(
    db_path: &str,
    saved_store: &mut Option<Arc<SqliteWalStore>>,
    ids: Vec<String>,
    check_wallet: bool,
    network: WithdrawalNetwork,
) -> Result<(Vec<SupplyOperation>, LocalWork, bool), String> {
    let db_path = db_path.to_owned();
    let store = saved_store.take();
    let (store, history) = tokio::task::spawn_blocking(move || {
        let store = match store {
            Some(store) => store,
            None => Arc::new(SqliteWalStore::new_read_only_with_busy_timeout(&db_path, 30_000)?),
        };
        let operations = if ids.is_empty() {
            store.recent_supply_operations()?
        } else {
            store.supply_history(&ids)?
        };
        let work = if operations
            .iter()
            .any(|op| op.active() && !matches!(op.phase, SupplyPhase::NeedsReview { .. }))
        {
            LocalWork::Supply
        } else if check_wallet && !store.pending_wallet_withdrawals()?.is_empty() {
            LocalWork::Wallet
        } else {
            LocalWork::Idle
        };
        let due = !store.due_checks(&network, crate::utils::now_ts())?.is_empty();
        Ok::<_, anyhow::Error>((store, (operations, work, due)))
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    *saved_store = Some(store);
    Ok(history)
}

/// Advances manual operations after checking the socket and taking the local database lease.
async fn advance(
    ctx: Arc<PipelineContext>,
    socket: &Path,
    cursor: &mut i64,
    work: LocalWork,
    due_alerts: Option<&dyn Watchdog>,
) -> Result<(), SupplyError> {
    if let SupplyRoute::Standalone(_lease) = supply_route(socket, Path::new(&ctx.config.db_path)).await? {
        let wal = Arc::new(
            SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?,
        );
        let operations = SupplyOperations::new(ctx.clone(), wal.clone());
        if let Some(alerts) = due_alerts
            && let Err(error) = operations.recover_payouts(alerts).await
        {
            tracing::warn!("Standalone withdrawal checks failed: {error:#}");
        }
        match work {
            LocalWork::Idle => return Ok(()),
            LocalWork::Wallet => {
                return main_wallet::recover(&ctx, &wal)
                    .await
                    .map_err(|error| SupplyError::Storage(error.to_string()));
            }
            LocalWork::Supply => {}
        }
        if let Err(error) = operations.recover_holding_scope(cursor).await {
            tracing::warn!("Liquidation holding scope recovery failed: {error:#}");
        }
        operations
            .tick()
            .await
            .map_err(|error| SupplyError::Storage(error.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/supply_runtime.rs"]
mod tests;
