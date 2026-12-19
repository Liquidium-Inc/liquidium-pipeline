//! Runs manual pool operations locally, or forwards them while the daemon owns the database.
use crate::{
    context::PipelineContext,
    control_plane::{SupplyBackend, SupplyRoute, daemon_supply_history, run_supply_command, supply_route},
    liquidation::supply_service::{
        SupplyCommand, SupplyError, SupplyOperation, SupplyOperations, SupplyPhase, SupplyRequest,
    },
    persistance::sqlite::SqliteWalStore,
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

fn operations(ctx: Arc<PipelineContext>) -> Result<Arc<SupplyOperations>, SupplyError> {
    let wal = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
    Ok(SupplyOperations::new(ctx, Arc::new(wal)))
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
        SupplyCommand::Submit(request),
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
    let mut local_store = None;
    let mut cursor = 0;
    loop {
        interval.tick().await;
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let started_at = Instant::now();
        let ids = tracked.borrow().clone();
        let mut check_due = false;
        let result = match backend {
            SupplyBackend::Daemon => match daemon_supply_history(&socket, &ids).await {
                Ok(Some(operations)) => Ok(operations),
                Ok(None) => Err(format!("daemon unavailable at {}", socket.display())),
                Err(error) => Err(error.to_string()),
            },
            SupplyBackend::Standalone => {
                local_history(&ctx.config.db_path, &mut local_store, ids)
                    .await
                    .map(|(operations, due)| {
                        check_due = due;
                        operations
                    })
            }
        };
        let advance_supply = backend == SupplyBackend::Standalone
            && result.as_ref().is_ok_and(|operations| {
                operations
                    .iter()
                    .any(|op| op.active() && !matches!(op.phase, SupplyPhase::NeedsReview { .. }))
            });
        if ui_tx.send(UiEvent::SupplyHistory { started_at, result }).is_err() {
            break;
        }
        let due_alerts = alerts.as_deref().filter(|_| check_due);
        if (advance_supply || due_alerts.is_some())
            && let Err(error) = advance(ctx.clone(), &socket, &mut cursor, advance_supply, due_alerts).await
        {
            tracing::warn!("manual supply step failed: {error}");
        }
    }
}

async fn local_history(
    db_path: &str,
    saved_store: &mut Option<Arc<SqliteWalStore>>,
    ids: Vec<String>,
) -> Result<(Vec<SupplyOperation>, bool), String> {
    let db_path = db_path.to_owned();
    let store = saved_store.take();
    let (store, history) = tokio::task::spawn_blocking(move || {
        let store = match store {
            Some(store) => store,
            None => Arc::new(SqliteWalStore::new_read_only_with_busy_timeout(&db_path, 30_000)?),
        };
        let history = if ids.is_empty() {
            store.recent_supply_operations()
        } else {
            store.supply_history(&ids)
        };
        let due = store
            .due_checks(crate::utils::now_ts())
            .is_ok_and(|checks| !checks.is_empty());
        Ok::<_, anyhow::Error>((
            store,
            history
                .map(|operations| (operations, due))
                .map_err(|error| error.to_string()),
        ))
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())?;
    *saved_store = Some(store);
    history
}

/// Advances manual operations after checking the socket and taking the local database lease.
async fn advance(
    ctx: Arc<PipelineContext>,
    socket: &Path,
    cursor: &mut i64,
    run_supply: bool,
    due_alerts: Option<&dyn Watchdog>,
) -> Result<(), SupplyError> {
    if let SupplyRoute::Standalone(_lease) = supply_route(socket, Path::new(&ctx.config.db_path)).await? {
        let operations = operations(ctx)?;
        if let Some(alerts) = due_alerts
            && let Err(error) = operations.recover_payouts(alerts).await
        {
            tracing::warn!("Standalone withdrawal checks failed: {error:#}");
        }
        if !run_supply {
            return Ok(());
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
