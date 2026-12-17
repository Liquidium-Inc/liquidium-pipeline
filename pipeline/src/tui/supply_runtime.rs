//! Runs manual pool operations locally, or forwards them while the daemon owns the database.
use crate::{
    context::PipelineContext,
    control_plane::{SupplyRoute, run_supply_command, supply_route},
    liquidation::supply_service::{SupplyCommand, SupplyError, SupplyOperation, SupplyOperations, SupplyRequest},
    persistance::sqlite::SqliteWalStore,
};
use std::{path::Path, sync::Arc};

fn operations(ctx: Arc<PipelineContext>) -> Result<Arc<SupplyOperations>, SupplyError> {
    let wal = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
    Ok(SupplyOperations::new(ctx, Arc::new(wal)))
}

/// Initializes the local journal only when no daemon is using the execution database.
pub(super) async fn initialize(ctx: &PipelineContext, socket: &Path) -> Result<(), SupplyError> {
    if let Some(SupplyRoute::Standalone(_lease)) = supply_route(socket, Path::new(&ctx.config.db_path)).await? {
        SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
    }
    Ok(())
}

/// Journals the request locally or sends the same id to the daemon without retrying an uncertain reply.
pub(super) async fn submit(
    ctx: Arc<PipelineContext>,
    socket: &Path,
    request: SupplyRequest,
) -> Result<SupplyOperation, SupplyError> {
    run_supply_command(ctx, socket, SupplyCommand::Submit(request)).await
}

/// Advances manual operations after checking the socket and taking the local database lease.
pub(super) async fn advance(ctx: Arc<PipelineContext>, socket: &Path, cursor: &mut i64) -> Result<(), SupplyError> {
    if let Some(SupplyRoute::Standalone(_lease)) = supply_route(socket, Path::new(&ctx.config.db_path)).await? {
        let operations = operations(ctx)?;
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
