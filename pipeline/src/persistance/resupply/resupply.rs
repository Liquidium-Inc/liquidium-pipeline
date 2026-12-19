//! Saves an automatic deposit only after validating its exact debit against current claims.
use anyhow::{Result, ensure};

use crate::liquidation::supply_service::{SupplyOperation, SupplyPhase};
use super::{
    sqlite::SqliteWalStore,
    supply_records::{check_deposit, insert_operation, supply_pool_is_owned},
};

#[cfg(test)]
#[path = "tests/persistence.rs"]
mod tests;

impl SqliteWalStore {
    /// Reserves the exact prepared debit before the worker can submit it.
    pub(crate) fn start_resupply(&self, operation: SupplyOperation) -> Result<()> {
        self.ensure_writable()?;
        ensure!(
            operation.request.action.uses_resupply() && matches!(operation.phase, SupplyPhase::Funding { .. }),
            "expected a prepared refill"
        );
        self.get_conn()?.immediate_transaction(|conn| {
            if supply_pool_is_owned(conn, operation.request.pool)? {
                return Ok(());
            }
            check_deposit(conn, &operation)?;
            insert_operation(conn, &operation)
        })
    }
}
