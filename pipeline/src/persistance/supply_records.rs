//! Stores manual supply operations separately from liquidation results.
use super::{LiqMetaWrapper, LiquidationIntentStatus, sqlite::SqliteWalStore, supply_reservations::dirty_ceiling};
use crate::liquidation::{
    supply_reservations::SupplyPositionKey,
    supply_service::{SupplyOperation, SupplyPhase, SupplyRequest},
};
use crate::{executors::executor::ExecutorRequest, stages::executor::ExecutionReceipt};
use anyhow::Result;
use candid::Principal;
use diesel::{
    Connection, OptionalExtension, QueryableByName, RunQueryDsl, SqliteConnection,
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
        let mut conn = self.get_conn()?;
        supply_pool_is_owned(&mut conn, pool)
    }

    pub(super) fn supply_mutation_pending(&self, pool: Principal) -> Result<bool> {
        let mut conn = self.get_conn()?;
        manual_supply_reserves_pool(&mut conn, pool)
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
        self.get_conn()?.immediate_transaction(|conn| {
        let changed =
            diesel::sql_query("UPDATE supply_operations SET active = ?, state_json = ? WHERE operation_id = ?")
                .bind::<Integer, _>(i32::from(operation.active()))
                .bind::<Text, _>(serde_json::to_string(operation)?)
                .bind::<Text, _>(&operation.request.id)
                .execute(conn)?;
        anyhow::ensure!(changed == 1, "supply operation is missing from the journal");
        if let SupplyPhase::Funding { profile, .. } | SupplyPhase::Withdrawing { profile, .. } = operation.phase {
            dirty_ceiling(conn, operation.request.pool, Some(profile))?;
        }
            if let Some(deposit) = &operation.resupply
                && !operation.active()
            {
                let fees = matches!(operation.phase, SupplyPhase::Completed { .. }).then(|| {
                    operation.token.as_ref().unwrap_or(&deposit.proceeds.token).fee() * 2u8
                });
                super::resupply::finish_resupply(conn, deposit, &operation.request.id, fees)?;
            }
        Ok(())
        })
    }

    /// Returns true for pending share changes, including held collateral when `pending_changes_only` is false.
    pub fn liquidation_supply_busy(&self, pool: Principal, pending_changes_only: bool) -> Result<bool> {
        let mut conn = self.get_conn()?;
        // Reads holdings and intents together because acceptance replaces the reservation with a holding.
        conn.transaction(|conn| {
            Ok(holdings_reserve_pool(conn, pool, pending_changes_only)?
                || pending_liquidations_reserve_pool(conn, pool)?)
        })
    }

    /// Returns true while any liquidation may still debit or credit the pool's shares.
    pub fn pending_supply_share_change(&self, pool: Principal) -> Result<bool> {
        let mut conn = self.get_conn()?;
        pending_liquidations_reserve_pool(&mut conn, pool)
    }
}

pub(super) fn supply_pool_is_owned(conn: &mut SqliteConnection, pool: Principal) -> Result<bool> {
    let active = diesel::sql_query("SELECT COUNT(*) AS count FROM supply_operations WHERE pool = ? AND active = 1")
        .bind::<Text, _>(pool.to_text())
        .get_result::<CountRow>(conn)?;
    Ok(active.count != 0)
}

/// Allows liquidations while automatic replenishment is waiting to prepare its deposit.
pub(super) fn manual_supply_reserves_pool(conn: &mut SqliteConnection, pool: Principal) -> Result<bool> {
    let active = diesel::sql_query("SELECT state_json FROM supply_operations WHERE pool = ? AND active = 1")
        .bind::<Text, _>(pool.to_text())
        .get_result::<JsonRow>(conn)
        .optional()?;
    let Some(active) = active else {
        return Ok(false);
    };
    let operation = active.operation()?;
    if operation.resupply.is_none() {
        return Ok(true);
    }
    let phase = match &operation.phase {
        SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
        phase => phase,
    };
    Ok(!matches!(phase, SupplyPhase::Queued))
}

/// Reads wrapped metadata and older receipts without treating unreadable records as released shares.
fn liquidation_metadata(json: &str) -> Result<LiqMetaWrapper> {
    serde_json::from_str(json)
        .or_else(|_| serde_json::from_str::<ExecutionReceipt>(json).map(LiqMetaWrapper::new))
        .map_err(Into::into)
}

fn any_liquidation_metadata(conn: &mut SqliteConnection, matches: impl Fn(LiqMetaWrapper) -> bool) -> Result<bool> {
    let rows = diesel::sql_query("SELECT meta_json AS state_json FROM liquidation_results").load::<JsonRow>(conn)?;
    for row in rows {
        if row.state_json.is_empty() || row.state_json == "{}" {
            continue;
        }
        if matches(liquidation_metadata(&row.state_json)?) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Checks open withdrawals first and includes held shares when the caller requests them.
pub(super) fn holdings_reserve_pool(
    conn: &mut SqliteConnection,
    pool: Principal,
    pending_changes_only: bool,
) -> Result<bool> {
    any_liquidation_metadata(conn, |meta| {
        meta.share_holding.is_some_and(|holding| {
            holding.pool == pool
                && (holding.open.is_some()
                    || (!pending_changes_only && holding.released_at.is_none() && holding.remaining() != 0u8))
        })
    })
}

/// Guards collateral whose share count has yet to be reconciled, including older receipts.
pub(super) fn has_unattributed_collateral(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<bool> {
    any_liquidation_metadata(conn, |meta| {
        if let Some(holding) = meta.share_holding {
            return holding.profile == key.profile
                && holding.pool == key.pool
                && (holding.open.is_some() || (holding.released_at.is_none() && holding.remaining() != 0u8));
        }
        let request = &meta.receipt.request.liquidation;
        request.collateral_pool_id == key.pool
            && meta.receipt.liquidation_result.is_some_and(|result| {
                result.collateral_share_receiver == Some(key.profile)
                    || (request.collateral_share_receiver == Some(key.profile) && !result.amounts.paid_nothing())
            })
    })
}

/// Reserves pools where an unresolved liquidation may burn or credit shares.
fn pending_liquidations_reserve_pool(
    conn: &mut SqliteConnection,
    pool: Principal,
) -> Result<bool> {
    let rows = diesel::sql_query(
        "SELECT intent.request_json AS state_json FROM liquidation_intents AS intent \
         WHERE intent.status IN (?, ?)",
    )
    .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
    .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
    .load::<JsonRow>(conn)?;
    for row in rows {
        let request: ExecutorRequest = serde_json::from_str(&row.state_json)?;
        if request.supply_change_pools().any(|affected| affected == pool) {
            return Ok(true);
        }
    }
    Ok(false)
}
