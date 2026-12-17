//! Stores manual supply operations separately from liquidation results.
use super::{
    LiqMetaWrapper, LiquidationIntentStatus, ResultStatus, ShareHolding, main_wallet::capacity, sqlite::SqliteWalStore,
    supply_reservations,
};
use crate::liquidation::{
    share_position_adapter::ledger_of,
    supply_reservations::SupplyPositionKey,
    supply_service::{SupplyAction, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet},
};
use crate::{executors::executor::ExecutorRequest, stages::executor::ExecutionReceipt};
use anyhow::Result;
use candid::{Nat, Principal};
use diesel::{
    Connection, OptionalExtension, QueryableByName, RunQueryDsl, SqliteConnection,
    connection::SimpleConnection,
    sql_types::{BigInt, Bool, Integer, Nullable, Text},
};
use serde::Deserialize;
use serde_json::Value;

#[path = "supply_records/payout.rs"]
mod payout;
pub(crate) use payout::SupplyPayoutConflict;

const RECENT_HISTORY_LIMIT: i32 = 20;

// Mirrors SupplyOperation::reserves_pool for the saved phase, including pre-upgrade rows.
const SUPPLY_POOL_RESERVATION: &str = "active = 1 AND CASE WHEN json_valid(state_json) THEN
    json_type(state_json, '$.withdrawal_claim') IS NOT 'array'
    AND json_type(state_json, '$.phase.AwaitingPayout') IS NOT 'object'
    AND json_type(state_json, '$.phase.NeedsReview.previous.AwaitingPayout') IS NOT 'object'
    ELSE 1 END";

/// Creates the pool reservation index and the liquidation scope journal.
pub(super) fn initialize_supply_records(conn: &mut SqliteConnection) -> Result<()> {
    conn.transaction(|conn| {
        conn.batch_execute(&format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_supply_exclusive_operation
             ON supply_operations(pool) WHERE {SUPPLY_POOL_RESERVATION};
             DROP INDEX IF EXISTS idx_supply_active_pool;
             DROP INDEX IF EXISTS idx_supply_pool_reservation;
             CREATE TABLE IF NOT EXISTS withdrawal_attempts(
                request_id TEXT PRIMARY KEY NOT NULL, profile TEXT NOT NULL, pool TEXT NOT NULL,
                destination TEXT NOT NULL, expiry BIGINT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS liquidation_admission (
                intent_id TEXT PRIMARY KEY NOT NULL, request_json TEXT NOT NULL
             );
             INSERT OR IGNORE INTO liquidation_admission SELECT intent_id, request_json FROM liquidation_intents
             WHERE json_valid(request_json) AND json_type(request_json, '$.liquidation') = 'object';
             CREATE TABLE IF NOT EXISTS payout_members (
                network TEXT NOT NULL, ledger TEXT NOT NULL, block TEXT NOT NULL,
                pool TEXT NOT NULL, outflow TEXT NOT NULL, input TEXT NOT NULL,
                owner_id TEXT NOT NULL, net TEXT NOT NULL,
                PRIMARY KEY(network, ledger, pool, outflow),
                UNIQUE(network, ledger, input)
             );
             CREATE INDEX IF NOT EXISTS payout_block ON payout_members(network, ledger, block);
             CREATE TABLE IF NOT EXISTS liquidation_holding_scope (
                liq_id TEXT PRIMARY KEY NOT NULL,
                pool TEXT,
                profile TEXT,
                CHECK ((pool IS NULL) = (profile IS NULL))
             );
             CREATE TABLE IF NOT EXISTS liquidation_holding_scope_evidence (
                liq_id TEXT PRIMARY KEY NOT NULL,
                evidence TEXT NOT NULL,
                recorded_at BIGINT NOT NULL
             );"
        ))?;
        Ok(())
    })
}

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
    /// Saves the signed call window before a withdrawal can run.
    pub(crate) fn track_withdrawal(
        &self,
        id: ic_agent::RequestId,
        profile: Principal,
        pool: Principal,
        destination: Principal,
        expiry: u64,
    ) -> Result<()> {
        self.ensure_writable()?;
        diesel::sql_query("INSERT INTO withdrawal_attempts VALUES (?,?,?,?,?)")
            .bind::<Text, _>(id.to_string())
            .bind::<Text, _>(profile.to_text())
            .bind::<Text, _>(pool.to_text())
            .bind::<Text, _>(destination.to_text())
            .bind::<BigInt, _>(i64::try_from(expiry)?)
            .execute(&mut self.get_conn()?)?;
        Ok(())
    }

    /// Rejects event attribution when another request could have produced the same outflow.
    pub(crate) fn unique_withdrawal(
        &self,
        id: &ic_agent::RequestId,
        key: SupplyPositionKey,
        destination: Principal,
        at: u64,
    ) -> Result<bool> {
        let at = i64::try_from(at)?;
        let rows = diesel::sql_query(
            "SELECT (COUNT(*) = 1 AND MIN(request_id) = ?) AS count FROM withdrawal_attempts
            WHERE profile = ? AND pool = ? AND destination = ? AND expiry BETWEEN ? AND ?",
        )
        .bind::<Text, _>(id.to_string())
        .bind::<Text, _>(key.profile.to_text())
        .bind::<Text, _>(key.pool.to_text())
        .bind::<Text, _>(destination.to_text())
        .bind::<BigInt, _>(at.saturating_sub(crate::liquidation::supply_service::CLOCK_MARGIN_SECS))
        .bind::<BigInt, _>(at.saturating_add(
            crate::liquidation::supply_service::CLOCK_MARGIN_SECS
                + crate::liquidation::share_position_adapter::WITHDRAW_EXPIRY_SECS,
        ))
        .get_result::<CountRow>(&mut self.get_conn()?)?;
        Ok(rows.count == 1)
    }

    /// Returns every active operation plus the most recent journal entries.
    pub fn recent_supply_operations(&self) -> Result<Vec<SupplyOperation>> {
        self.supply_history(&[])
    }

    /// Includes explicitly tracked operations even after they leave the recent history window.
    pub(crate) fn supply_history(&self, tracked_ids: &[String]) -> Result<Vec<SupplyOperation>> {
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
             ) OR operation_id IN (SELECT value FROM json_each(?))
             ORDER BY rowid DESC",
        )
        .bind::<Integer, _>(RECENT_HISTORY_LIMIT)
        .bind::<Text, _>(serde_json::to_string(tracked_ids)?)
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

    /// Returns credited refills so the exporter can recover missed fees after a restart.
    pub(crate) fn completed_refills(&self) -> Result<Vec<SupplyOperation>> {
        diesel::sql_query(
            "SELECT state_json FROM supply_operations WHERE active = 0
             AND json_type(state_json, '$.resupply') = 'object'
             AND json_type(state_json, '$.phase.Completed') = 'object' ORDER BY rowid",
        )
        .load::<JsonRow>(&mut self.get_conn()?)?
        .into_iter()
        .map(JsonRow::operation)
        .collect()
    }

    /// Returns unresolved operations, oldest first.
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

    /// Saves the current phase and updates pool reservation through the journal index.
    pub fn save_supply_operation(&self, operation: &SupplyOperation) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            payout::verify_payout_attribution(conn, operation)?;
            capacity::deposit(conn, operation)?;
            let changed =
                diesel::sql_query("UPDATE supply_operations SET active = ?, state_json = ? WHERE operation_id = ?")
                    .bind::<Integer, _>(i32::from(operation.active()))
                    .bind::<Text, _>(serde_json::to_string(operation)?)
                    .bind::<Text, _>(&operation.request.id)
                    .execute(conn)?;
            anyhow::ensure!(changed == 1, "supply operation is missing from the journal");
            supply_reservations::apply_manual_change(conn, operation)?;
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

pub(super) fn main_deposit_ledger(operation: &SupplyOperation) -> Option<Principal> {
    if !matches!(
        operation.request.action,
        SupplyAction::Deposit {
            source: SupplyWallet::Main
        }
    ) {
        return None;
    }
    let phase = match &operation.phase {
        SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
        phase => phase,
    };
    if !matches!(phase, SupplyPhase::Funding { .. }) {
        return None;
    }
    operation.token.as_ref().and_then(|token| ledger_of(token).ok())
}

pub(super) fn legacy_deposit_in_funding(
    conn: &mut SqliteConnection,
    owner: Principal,
    ledger: Principal,
) -> Result<bool> {
    let active =
        diesel::sql_query("SELECT state_json FROM supply_operations WHERE active = 1").load::<JsonRow>(conn)?;
    for row in active {
        let operation = row.operation()?;
        if operation.owner == owner
            && operation.resupply.is_none()
            && operation.main_debit.is_none()
            && main_deposit_ledger(&operation) == Some(ledger)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn supply_pool_is_owned(conn: &mut SqliteConnection, pool: Principal) -> Result<bool> {
    let active = diesel::sql_query(format!(
        "SELECT COUNT(*) AS count FROM supply_operations WHERE pool = ? AND {SUPPLY_POOL_RESERVATION}"
    ))
    .bind::<Text, _>(pool.to_text())
    .get_result::<CountRow>(conn)?;
    Ok(active.count != 0)
}

/// Blocks a ceiling rebuild while a deposit can credit shares or a withdrawal can still burn them.
pub(super) fn manual_change_pending(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<bool> {
    for row in diesel::sql_query("SELECT state_json FROM supply_operations WHERE pool = ? AND active = 1")
        .bind::<Text, _>(key.pool.to_text())
        .load::<JsonRow>(conn)?
    {
        let op = row.operation()?;
        let phase = match &op.phase {
            SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
            phase => phase,
        };
        if matches!(phase, SupplyPhase::Withdrawing { profile, .. } if *profile == key.profile)
            || (matches!(op.request.action, SupplyAction::Deposit { .. }) && !matches!(phase, SupplyPhase::Queued))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Protects legacy withdrawals that have no fixed share claim.
pub(super) fn manual_supply_reserves_pool(conn: &mut SqliteConnection, pool: Principal) -> Result<bool> {
    let active = diesel::sql_query(format!(
        "SELECT state_json FROM supply_operations WHERE pool = ? AND {SUPPLY_POOL_RESERVATION}"
    ))
    .bind::<Text, _>(pool.to_text())
    .get_result::<JsonRow>(conn)
    .optional()?;
    let Some(active) = active else {
        return Ok(false);
    };
    let operation = active.operation()?;
    let phase = match &operation.phase {
        SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
        phase => phase,
    };
    Ok(matches!(phase, SupplyPhase::Withdrawing { .. }) && operation.withdrawal_claim.is_none())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HoldingScope {
    NoShares,
    Shares { pool: Principal, profile: Principal },
}

pub(super) fn record_holding_scope(conn: &mut SqliteConnection, id: &str, scope: HoldingScope) -> Result<()> {
    let (pool, profile) = match scope {
        HoldingScope::NoShares => (None, None),
        HoldingScope::Shares { pool, profile } => (Some(pool.to_text()), Some(profile.to_text())),
    };
    diesel::sql_query(
        "INSERT INTO liquidation_holding_scope (liq_id, pool, profile) VALUES (?, ?, ?)
         ON CONFLICT(liq_id) DO NOTHING",
    )
    .bind::<Text, _>(id)
    .bind::<Nullable<Text>, _>(pool)
    .bind::<Nullable<Text>, _>(profile)
    .execute(conn)?;
    Ok(())
}

#[derive(QueryableByName)]
pub(crate) struct UnscopedHolding {
    #[diesel(sql_type = BigInt)]
    pub(crate) cursor: i64,
    #[diesel(sql_type = Text)]
    pub(crate) liq_id: String,
}

const LOCAL_HOLDING_POOL: &str = "CASE WHEN json_valid(result.meta_json) THEN COALESCE(
    json_extract(result.meta_json, '$.share_holding.pool'),
    json_extract(result.meta_json, '$.receipt.request.liquidation.collateral_pool_id'),
    json_extract(result.meta_json, '$.request.liquidation.collateral_pool_id')
) END";

const INTAKE_HOLDING_POOL: &str = "COALESCE(
    CASE WHEN json_valid(intent.receipt_json)
        THEN json_extract(intent.receipt_json, '$.request.liquidation.collateral_pool_id') END,
    CASE WHEN json_valid(intent.request_json)
        THEN json_extract(intent.request_json, '$.liquidation.collateral_pool_id') END
)";

fn find_unscoped_holding(
    conn: &mut SqliteConnection,
    cursor: i64,
    id: Option<&str>,
) -> Result<Option<UnscopedHolding>> {
    diesel::sql_query(format!(
        "SELECT result.rowid AS cursor, result.liq_id FROM liquidation_results AS result
         LEFT JOIN liquidation_holding_scope AS scope USING (liq_id)
         LEFT JOIN liquidation_intents AS intent ON intent.liquidation_id = result.liq_id
         WHERE result.rowid > ? AND result.status != ? AND scope.liq_id IS NULL
         AND (? IS NULL OR result.liq_id = ?)
         AND result.meta_json NOT IN ('', '{{}}')
         AND ({LOCAL_HOLDING_POOL}) IS NULL AND ({INTAKE_HOLDING_POOL}) IS NULL
         ORDER BY result.rowid LIMIT 1"
    ))
    .bind::<BigInt, _>(cursor)
    .bind::<Integer, _>(ResultStatus::Succeeded as i32)
    .bind::<Nullable<Text>, _>(id)
    .bind::<Nullable<Text>, _>(id)
    .get_result::<UnscopedHolding>(conn)
    .optional()
    .map_err(Into::into)
}

impl SqliteWalStore {
    /// Returns one unreadable row without saved scope so recovery can advance before querying Lending.
    pub(crate) fn unscoped_holding_after(&self, cursor: i64) -> Result<Option<UnscopedHolding>> {
        let mut conn = self.get_conn()?;
        find_unscoped_holding(&mut conn, cursor, None)
    }

    /// Records operator-verified scope and evidence for a row that still lacks attribution.
    pub(crate) fn reconcile_holding_scope(&self, id: &str, scope: HoldingScope, evidence: &str) -> Result<()> {
        self.ensure_writable()?;
        anyhow::ensure!(!evidence.trim().is_empty(), "holding scope requires Lending evidence");
        self.get_conn()?.immediate_transaction(|conn| {
            anyhow::ensure!(
                find_unscoped_holding(conn, 0, Some(id))?.is_some(),
                "liquidation has no unscoped holding"
            );
            record_holding_scope(conn, id, scope)?;
            diesel::sql_query(
                "INSERT INTO liquidation_holding_scope_evidence (liq_id, evidence, recorded_at) VALUES (?, ?, ?)",
            )
            .bind::<Text, _>(id)
            .bind::<Text, _>(evidence)
            .bind::<BigInt, _>(crate::utils::now_ts())
            .execute(conn)?;
            Ok(())
        })
    }

    pub(crate) fn record_holding_scope(&self, id: &str, scope: HoldingScope) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        record_holding_scope(&mut conn, id, scope)
    }
}

#[derive(QueryableByName)]
struct HoldingRow {
    #[diesel(sql_type = Integer)]
    status: i32,
    #[diesel(sql_type = Text)]
    meta_json: String,
    #[diesel(sql_type = Nullable<Text>)]
    receipt_json: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    request_json: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    scope_id: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    scope_pool: Option<String>,
}

impl HoldingRow {
    /// Checks share state directly so unreadable venue fields cannot hide a valid holding.
    fn reserves(&self, pool: Principal, pending_changes_only: bool) -> bool {
        let metadata = serde_json::from_str::<Value>(&self.meta_json).ok();
        if let Some(holding) = metadata
            .as_ref()
            .and_then(|meta| meta.get("share_holding"))
            .filter(|value| !value.is_null())
        {
            if let Some(holding_pool) = holding.get("pool").and_then(|value| Principal::deserialize(value).ok()) {
                if holding_pool != pool {
                    return false;
                }
                return ShareHolding::deserialize(holding).ok().is_none_or(|holding| {
                    holding.debit_pending()
                        || (!pending_changes_only && holding.released_at.is_none() && holding.remaining() != 0u8)
                });
            }
        }
        self.unreadable_holding_reserves(metadata.as_ref(), pool, pending_changes_only)
    }

    /// Uses the intake journal for scope when the result lost its share state.
    fn unreadable_holding_reserves(
        &self,
        metadata: Option<&Value>,
        pool: Principal,
        pending_changes_only: bool,
    ) -> bool {
        // Allows deposits when the watcher cannot advance the parked withdrawal.
        if pending_changes_only && self.status == ResultStatus::Unresumable as i32 {
            return false;
        }
        if self.scope_id.is_some() {
            return self
                .scope_pool
                .as_deref()
                .and_then(|pool| Principal::from_text(pool).ok())
                == Some(pool);
        }
        let receipt = metadata
            .and_then(|meta| receipt_scope(meta.get("receipt").unwrap_or(meta)))
            .or_else(|| {
                let receipt = serde_json::from_str(self.receipt_json.as_deref()?).ok()?;
                receipt_scope(&receipt)
            });
        if let Some((receipt_pool, shares_possible)) = receipt {
            let has_holding = metadata.is_some_and(|meta| is_present(meta.get("share_holding")));
            return receipt_pool == pool && (shares_possible || has_holding);
        }
        let intent_request = self
            .request_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<Value>(json).ok());
        if let Some((request_pool, wants_shares)) = intent_request.as_ref().and_then(request_scope) {
            return request_pool == pool && wants_shares;
        }
        !pending_changes_only && !self.meta_json.is_empty() && self.meta_json != "{}"
    }
}

fn receipt_scope(receipt: &Value) -> Option<(Principal, bool)> {
    let (pool, wants_shares) = request_scope(receipt.get("request")?)?;
    let shares_possible = wants_shares
        || receipt
            .get("liquidation_result")
            .is_none_or(|result| !result.is_object() || is_present(result.get("collateral_share_receiver")));
    Some((pool, shares_possible))
}

fn request_scope(request: &Value) -> Option<(Principal, bool)> {
    let liquidation = request.get("liquidation")?;
    let pool = Principal::deserialize(liquidation.get("collateral_pool_id")?).ok()?;
    Some((pool, is_present(liquidation.get("collateral_share_receiver"))))
}

fn is_present(value: Option<&Value>) -> bool {
    value.is_some_and(|value| !value.is_null())
}

/// Checks open withdrawals first and includes held shares when the caller requests them.
pub(super) fn holdings_reserve_pool(
    conn: &mut SqliteConnection,
    pool: Principal,
    pending_changes_only: bool,
) -> Result<bool> {
    let rows = diesel::sql_query(
        "SELECT result.status, result.meta_json, intent.receipt_json, intent.request_json,
                scope.liq_id AS scope_id, scope.pool AS scope_pool
         FROM liquidation_results AS result
         LEFT JOIN liquidation_intents AS intent ON intent.liquidation_id = result.liq_id
         LEFT JOIN liquidation_holding_scope AS scope ON scope.liq_id = result.liq_id
         WHERE result.status != ?",
    )
    .bind::<Integer, _>(ResultStatus::Succeeded as i32)
    .load::<HoldingRow>(conn)?;
    Ok(rows.iter().any(|row| row.reserves(pool, pending_changes_only)))
}

fn liquidation_metadata(json: &str) -> Result<LiqMetaWrapper> {
    serde_json::from_str(json)
        .or_else(|_| serde_json::from_str::<ExecutionReceipt>(json).map(LiqMetaWrapper::new))
        .map_err(Into::into)
}

// Projects the pool of an unresolved share holding, or an empty string for rows with no share work.
// Leaves malformed metadata unknown so the guard fails closed if the pool cannot be determined.
const ACTIVE_HOLDING_POOL: &str = "CASE WHEN json_valid(meta_json) THEN CASE
    WHEN json_type(meta_json, '$.share_holding') = 'object' THEN
        CASE WHEN json_extract(meta_json, '$.share_holding.released_at') IS NULL
                  OR json_type(meta_json, '$.share_holding.open') = 'object'
             THEN json_extract(meta_json, '$.share_holding.pool') ELSE '' END
    WHEN COALESCE(json_type(meta_json, '$.receipt.request'), json_type(meta_json, '$.request')) = 'object' THEN
        CASE WHEN COALESCE(json_extract(meta_json, '$.receipt.request.liquidation.collateral_share_receiver'),
                          json_extract(meta_json, '$.receipt.liquidation_result.collateral_share_receiver'),
                          json_extract(meta_json, '$.request.liquidation.collateral_share_receiver'),
                          json_extract(meta_json, '$.liquidation_result.collateral_share_receiver')) IS NOT NULL
             THEN COALESCE(json_extract(meta_json, '$.receipt.request.liquidation.collateral_pool_id'),
                           json_extract(meta_json, '$.request.liquidation.collateral_pool_id')) ELSE '' END
    WHEN meta_json = '{}' THEN '' END END";

pub(super) fn initialize_holding_index(conn: &mut SqliteConnection) -> Result<()> {
    conn.batch_execute(&format!(
        "CREATE INDEX IF NOT EXISTS idx_active_share_holding_pool \
        ON liquidation_results ({ACTIVE_HOLDING_POOL});"
    ))?;
    Ok(())
}

const INTAKE_SHARE_PROFILE: &str = "COALESCE(
    CASE WHEN json_valid(intent.receipt_json) THEN COALESCE(
        json_extract(intent.receipt_json, '$.liquidation_result.collateral_share_receiver'),
        json_extract(intent.receipt_json, '$.request.liquidation.collateral_share_receiver')
    ) END,
    CASE WHEN json_valid(intent.request_json)
        THEN json_extract(intent.request_json, '$.liquidation.collateral_share_receiver') END
)";

/// Guards collateral in this position even if the remaining execution metadata is unreadable.
pub(super) fn earmarked_shares(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<Option<Nat>> {
    #[derive(QueryableByName)]
    struct ScopedHolding {
        #[diesel(sql_type = Text)]
        meta_json: String,
        #[diesel(sql_type = Bool)]
        fallback_scope: bool,
    }

    let rows = diesel::sql_query(format!(
        "SELECT result.meta_json, ({ACTIVE_HOLDING_POOL}) IS NULL AS fallback_scope
         FROM liquidation_results AS result
         LEFT JOIN liquidation_holding_scope AS scope ON scope.liq_id = result.liq_id
         LEFT JOIN liquidation_intents AS intent ON intent.liquidation_id = result.liq_id
         WHERE result.status != ? AND (({ACTIVE_HOLDING_POOL}) = ?
           OR (({ACTIVE_HOLDING_POOL}) IS NULL AND (scope.pool = ? AND scope.profile = ?
             OR (scope.liq_id IS NULL AND ({INTAKE_HOLDING_POOL}) = ? AND ({INTAKE_SHARE_PROFILE}) = ?))))"
    ))
    .bind::<Integer, _>(ResultStatus::Succeeded as i32)
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Text, _>(key.profile.to_text())
    .load::<ScopedHolding>(conn)?;
    let mut total = Nat::from(0u8);
    for row in rows {
        if row.fallback_scope {
            return Ok(None);
        }
        let Ok(meta) = liquidation_metadata(&row.meta_json) else {
            return Ok(None);
        };
        if let Some(holding) = meta.share_holding {
            if holding.profile == key.profile
                && holding.pool == key.pool
                && holding.released_at.is_none()
                && (holding.remaining() != 0u8 || holding.debit_pending())
            {
                let Some(shares) = holding.earmarked_shares else {
                    return Ok(None);
                };
                total += shares;
            }
        } else if meta.receipt.liquidation_result.is_some_and(|result| {
            result.collateral_share_receiver == Some(key.profile)
                || (meta.receipt.request.liquidation.collateral_share_receiver == Some(key.profile)
                    && !result.amounts.paid_nothing())
        }) {
            return Ok(None);
        }
    }
    Ok(Some(total))
}

/// Keeps a fresh position balance from adopting shares whose liquidation is still unscoped.
pub(super) fn has_unscoped_holding(conn: &mut SqliteConnection) -> Result<bool> {
    Ok(find_unscoped_holding(conn, 0, None)?.is_some())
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
