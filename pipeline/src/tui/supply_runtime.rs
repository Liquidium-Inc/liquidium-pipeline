//! Runs manual pool operations locally, or forwards them while the daemon owns the database.
use crate::{
    context::PipelineContext,
    control_plane::{run_supply_command, supply_db_lease},
    liquidation::supply_service::{SupplyCommand, SupplyError, SupplyOperation, SupplyOperations, SupplyRequest},
    persistance::sqlite::SqliteWalStore,
};
use std::{path::Path, sync::Arc};

fn operations(ctx: Arc<PipelineContext>) -> Result<Arc<SupplyOperations>, SupplyError> {
    let wal = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| SupplyError::Storage(error.to_string()))?;
    Ok(SupplyOperations::new(ctx, Arc::new(wal)))
}

/// Initializes the local journal only when no daemon is using the execution database.
pub(super) fn initialize(ctx: &PipelineContext) -> Result<(), SupplyError> {
    let lease = supply_db_lease(ctx)?;
    if let Some(_lease) = lease {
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

/// Advances only manual operations while the database lease proves the daemon is not running.
pub(super) async fn advance(ctx: Arc<PipelineContext>) -> Result<(), SupplyError> {
    let lease = supply_db_lease(&ctx)?;
    if let Some(_lease) = lease {
        operations(ctx)?
            .tick()
            .await
            .map_err(|error| SupplyError::Storage(error.to_string()))?;
    }
    Ok(())
}
