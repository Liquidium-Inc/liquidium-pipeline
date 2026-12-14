//! Stores manual supply operations separately from liquidation results.
use super::{LiqMetaWrapper, LiquidationIntentStatus, sqlite::SqliteWalStore};
use crate::liquidation::supply_service::{SupplyOperation, SupplyRequest};
use crate::{executors::executor::ExecutorRequest, stages::executor::ExecutionReceipt};
use anyhow::Result;
use candid::Principal;
use diesel::{
    OptionalExtension, QueryableByName, RunQueryDsl, SqliteConnection,
    sql_types::{Integer, Text},
};

const RECENT_HISTORY_LIMIT: i32 = 20;

#[derive(QueryableByName)]
struct JsonRow {
    #[diesel(sql_type = Text)]
    state_json: String,
}

impl JsonRow {
    fn operation(self) -> Result<SupplyOperation> {
        serde_json::from_str(&self.state_json).map_err(Into::into)
    }
}

#[derive(QueryableByName)]
struct CountRow {
    #[diesel(sql_type = Integer)]
    count: i32,
}

impl SqliteWalStore {
    /// Returns every active operation plus the most recent journal entries.
    pub fn recent_supply_operations(&self) -> Result<Vec<SupplyOperation>> {
        // Allows older databases to be viewed before their first manual supply operation initializes the journal.
        let table_count = diesel::sql_query(
            "SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'table' AND name = 'supply_operations'",
        )
        .get_result::<CountRow>(&mut self.get_conn()?)?
        .count;
        if table_count == 0 {
            return Ok(Vec::new());
        }
        // Keeps unresolved operations visible even after they leave the recent history window.
        diesel::sql_query(
            "SELECT state_json FROM supply_operations
             WHERE active = 1 OR rowid IN (
                 SELECT rowid FROM supply_operations ORDER BY rowid DESC LIMIT ?
             )
             ORDER BY rowid DESC",
        )
        .bind::<Integer, _>(RECENT_HISTORY_LIMIT)
        .load::<JsonRow>(&mut self.get_conn()?)?
        .into_iter()
        .map(JsonRow::operation)
        .collect()
    }

    /// Returns the saved operation for an exact request id.
    pub fn supply_operation(&self, id: &str) -> Result<Option<SupplyOperation>> {
        diesel::sql_query("SELECT state_json FROM supply_operations WHERE operation_id = ?")
            .bind::<Text, _>(id)
            .get_result::<JsonRow>(&mut self.get_conn()?)
            .optional()?
            .map(JsonRow::operation)
            .transpose()
    }

    /// Returns operations that still reserve a pool, oldest first.
    pub fn active_supply_operations(&self) -> Result<Vec<SupplyOperation>> {
        diesel::sql_query("SELECT state_json FROM supply_operations WHERE active = 1 ORDER BY rowid")
            .load::<JsonRow>(&mut self.get_conn()?)?
            .into_iter()
            .map(JsonRow::operation)
            .collect()
    }

    /// Returns true while a manual operation keeps the pool reserved.
    pub fn supply_pool_busy(&self, pool: Principal) -> Result<bool> {
        Ok(
            diesel::sql_query("SELECT COUNT(*) AS count FROM supply_operations WHERE pool = ? AND active = 1")
                .bind::<Text, _>(pool.to_text())
                .get_result::<CountRow>(&mut self.get_conn()?)?
                .count
                != 0,
        )
    }

    /// Inserts a new request or returns the matching operation already stored under its id.
    pub fn insert_supply_operation(
        &self,
        request: SupplyRequest,
        owner: Principal,
        lending_canister: Principal,
        ic_url: String,
    ) -> Result<SupplyOperation> {
        self.ensure_writable()?;
        let operation = SupplyOperation::new(request, owner, lending_canister, ic_url);
        // Lets the unique indexes refuse duplicate ids and concurrent reservations of the same pool.
        diesel::sql_query(
            "INSERT OR IGNORE INTO supply_operations(operation_id, pool, active, state_json) VALUES (?, ?, 1, ?)",
        )
        .bind::<Text, _>(&operation.request.id)
        .bind::<Text, _>(operation.request.pool.to_text())
        .bind::<Text, _>(serde_json::to_string(&operation)?)
        .execute(&mut self.get_conn()?)?;
        let saved = self
            .supply_operation(&operation.request.id)?
            .ok_or_else(|| anyhow::anyhow!("operation was not saved"))?;
        anyhow::ensure!(
            saved.request == operation.request,
            "operation id already belongs to a different request"
        );
        Ok(saved)
    }

    /// Saves the current phase and releases the pool only when the operation becomes terminal.
    pub fn save_supply_operation(&self, operation: &SupplyOperation) -> Result<()> {
        self.ensure_writable()?;
        let changed =
            diesel::sql_query("UPDATE supply_operations SET active = ?, state_json = ? WHERE operation_id = ?")
                .bind::<Integer, _>(i32::from(operation.active()))
                .bind::<Text, _>(serde_json::to_string(operation)?)
                .bind::<Text, _>(&operation.request.id)
                .execute(&mut self.get_conn()?)?;
        anyhow::ensure!(changed == 1, "supply operation is missing from the journal");
        Ok(())
    }

    /// Returns true for pending share changes, including held collateral when `pending_changes_only` is false.
    pub fn liquidation_supply_busy(&self, pool: Principal, pending_changes_only: bool) -> Result<bool> {
        let mut conn = self.get_conn()?;
        if holdings_reserve_pool(&mut conn, pool, pending_changes_only)? {
            return Ok(true);
        }
        pending_liquidations_reserve_pool(&mut conn, pool)
    }
}

/// Reads wrapped metadata and older receipts without treating unreadable records as released shares.
fn liquidation_metadata(json: &str) -> Result<LiqMetaWrapper> {
    serde_json::from_str(json)
        .or_else(|_| serde_json::from_str::<ExecutionReceipt>(json).map(LiqMetaWrapper::new))
        .map_err(Into::into)
}

/// Checks open withdrawals first and includes held shares when the caller requests them.
fn holdings_reserve_pool(conn: &mut SqliteConnection, pool: Principal, pending_changes_only: bool) -> Result<bool> {
    let rows = diesel::sql_query("SELECT meta_json AS state_json FROM liquidation_results").load::<JsonRow>(conn)?;
    for row in rows {
        if row.state_json.is_empty() || row.state_json == "{}" {
            continue;
        }
        let Some(holding) = liquidation_metadata(&row.state_json)?.share_holding else {
            continue;
        };
        if holding.pool != pool {
            continue;
        }
        // Blocks every manual action while a liquidation withdrawal or payout is unsettled.
        if holding.open.is_some() {
            return Ok(true);
        }
        // Allows deposits to add supply while preventing withdrawals from consuming held collateral.
        if !pending_changes_only && holding.released_at.is_none() && holding.remaining() != 0u8 {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Reserves pools whose share-paying liquidation call has not reached a known outcome.
fn pending_liquidations_reserve_pool(conn: &mut SqliteConnection, pool: Principal) -> Result<bool> {
    let rows = diesel::sql_query("SELECT request_json AS state_json FROM liquidation_intents WHERE status IN (?, ?)")
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .load::<JsonRow>(conn)?;
    for row in rows {
        let request: ExecutorRequest = serde_json::from_str(&row.state_json)?;
        if request.liquidation.collateral_pool_id == pool && request.liquidation.collateral_share_receiver.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}
