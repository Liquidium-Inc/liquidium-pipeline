//! Stores manual supply operations separately from liquidation results.
use super::{
    LiqMetaWrapper, LiquidationIntentStatus, ResultStatus, ShareHolding, WithdrawalNetwork, main_transfers,
    sqlite::{SqliteWalStore, trader},
    supply_reservations,
};
use crate::accounting::wallet::Wallet;
use crate::liquidation::{
    share_position_adapter::ledger_of,
    supply_reservations::SupplyPositionKey,
    supply_service::{SupplyAction, SupplyError, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet},
};
use crate::{executors::executor::ExecutorRequest, stages::executor::ExecutionReceipt};
use anyhow::Result;
use candid::{Nat, Principal};
use diesel::{
    Connection, OptionalExtension, QueryableByName, RunQueryDsl, SqliteConnection,
    connection::SimpleConnection,
    sql_types::{BigInt, Bool, Integer, Nullable, Text},
};

#[path = "supply_records/attribution.rs"]
pub(crate) mod attribution;
#[path = "supply_records/recovery.rs"]
pub(crate) mod recovery;

const RECENT_HISTORY_LIMIT: i32 = 20;

pub(super) const DEPOSIT_LEDGER: &str =
    "CASE WHEN json_valid(state_json) THEN json_extract(state_json,'$.token.Icp.ledger') END";
pub(super) const DEPOSIT_SOURCE: &str =
    "CASE WHEN json_valid(state_json) THEN json_extract(state_json,'$.request.action.Deposit.source') END";
pub(super) const SETTLED_DEPOSIT: &str = "CASE WHEN json_valid(state_json) THEN
    active = 0 OR json_type(state_json,'$.phase.Crediting') = 'object'
    OR json_type(state_json,'$.phase.NeedsReview.previous.Crediting') = 'object' END";

// Mirrors SupplyOperation::reserves_pool for the saved phase.
const SUPPLY_POOL_RESERVATION: &str = "active = 1 AND CASE WHEN json_valid(state_json) THEN
    json_type(state_json, '$.withdrawal_claim') IS NOT 'array'
    ELSE 1 END";

/// Creates the pool reservation index and the liquidation scope journal.
pub(super) fn initialize_supply_records(conn: &mut SqliteConnection) -> Result<()> {
    conn.transaction(|conn| {
        conn.batch_execute(&format!(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_supply_exclusive_operation
             ON supply_operations(pool) WHERE {SUPPLY_POOL_RESERVATION};
             CREATE INDEX IF NOT EXISTS idx_supply_pending ON supply_operations(active) WHERE active = 1;
             CREATE INDEX IF NOT EXISTS idx_supply_settled ON supply_operations(
                 {DEPOSIT_LEDGER}, {DEPOSIT_SOURCE}
             ) WHERE {SETTLED_DEPOSIT};
             CREATE TABLE IF NOT EXISTS withdrawal_attempts(
                request_id TEXT PRIMARY KEY NOT NULL, profile TEXT NOT NULL, pool TEXT NOT NULL,
                destination TEXT NOT NULL, expiry BIGINT NOT NULL,
                ic_url TEXT NOT NULL, lending_canister TEXT NOT NULL,
                absent INTEGER NOT NULL DEFAULT 0,
                outflow_id TEXT, accepted_at BIGINT, check_after BIGINT, check_failed INTEGER NOT NULL DEFAULT 0
             );
             DROP INDEX IF EXISTS idx_withdrawal_outflow;
             CREATE UNIQUE INDEX IF NOT EXISTS idx_network_withdrawal_outflow
                ON withdrawal_attempts(rtrim(ic_url, '/'), lending_canister, pool, outflow_id)
                WHERE outflow_id IS NOT NULL;
             DROP INDEX IF EXISTS idx_withdrawal_checks;
             CREATE INDEX IF NOT EXISTS idx_network_withdrawal_checks
                ON withdrawal_attempts(rtrim(ic_url, '/'), lending_canister, check_after, request_id)
                WHERE check_after IS NOT NULL;
             CREATE TABLE IF NOT EXISTS liquidation_holding_scope (
                liq_id TEXT PRIMARY KEY NOT NULL,
                pool TEXT,
                profile TEXT,
                evidence TEXT,
                recorded_at BIGINT,
                CHECK ((pool IS NULL) = (profile IS NULL)),
                CHECK ((evidence IS NULL) = (recorded_at IS NULL))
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

pub(super) fn record_attempt(
    conn: &mut SqliteConnection,
    id: impl std::fmt::Display,
    key: SupplyPositionKey,
    destination: Principal,
    expiry: u64,
    network: &WithdrawalNetwork,
) -> Result<()> {
    diesel::sql_query(
        "INSERT INTO withdrawal_attempts(request_id,profile,pool,destination,expiry,ic_url,lending_canister)
         VALUES (?,?,?,?,?,?,?)",
    )
    .bind::<Text, _>(id.to_string())
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Text, _>(destination.to_text())
    .bind::<BigInt, _>(i64::try_from(expiry)?)
    .bind::<Text, _>(&network.ic_url)
    .bind::<Text, _>(network.lending_canister.to_text())
    .execute(conn)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WithdrawalAttribution {
    AssignedElsewhere,
    Unique,
    Uncertain,
}

impl SqliteWalStore {
    /// Saves the signed call window before a withdrawal can run.
    #[cfg(test)]
    pub(crate) fn track_withdrawal(
        &self,
        id: ic_agent::RequestId,
        profile: Principal,
        pool: Principal,
        destination: Principal,
        expiry: u64,
    ) -> Result<()> {
        self.ensure_writable()?;
        record_attempt(
            &mut *self.get_conn()?,
            id,
            SupplyPositionKey { profile, pool },
            destination,
            expiry,
            &WithdrawalNetwork::test(),
        )
    }

    /// Stops recovery on a different network before an empty history can rule out a debit.
    pub(crate) fn matches_withdrawal(
        &self,
        id: &ic_agent::RequestId,
        key: SupplyPositionKey,
        destination: Principal,
        expiry: u64,
        network: &WithdrawalNetwork,
    ) -> Result<bool> {
        #[derive(QueryableByName)]
        struct Scope {
            #[diesel(sql_type = Bool)]
            same_network: bool,
            #[diesel(sql_type = Bool)]
            same_request: bool,
        }

        let scope = diesel::sql_query(
            "SELECT rtrim(ic_url, '/') = rtrim(?, '/') AND lending_canister = ? AS same_network,
                    profile = ? AND pool = ? AND destination = ? AND expiry = ? AS same_request
             FROM withdrawal_attempts WHERE request_id = ? AND absent = 0",
        )
        .bind::<Text, _>(&network.ic_url)
        .bind::<Text, _>(network.lending_canister.to_text())
        .bind::<Text, _>(key.profile.to_text())
        .bind::<Text, _>(key.pool.to_text())
        .bind::<Text, _>(destination.to_text())
        .bind::<BigInt, _>(i64::try_from(expiry)?)
        .bind::<Text, _>(id.to_string())
        .get_result::<Scope>(&mut self.get_conn()?)
        .optional()?;
        let Some(scope) = scope else { return Ok(false) };
        anyhow::ensure!(
            scope.same_network,
            "withdrawal belongs to another network or Lending canister"
        );
        Ok(scope.same_request)
    }

    /// Excludes proven outflows and checks which remaining requests could have produced this event.
    pub(crate) fn withdrawal_attribution(
        &self,
        id: &ic_agent::RequestId,
        key: SupplyPositionKey,
        destination: Principal,
        at: u64,
        outflow: &str,
    ) -> Result<WithdrawalAttribution> {
        #[derive(QueryableByName)]
        struct Attempt {
            #[diesel(sql_type = Text)]
            request_id: String,
            #[diesel(sql_type = Nullable<Text>)]
            outflow_id: Option<String>,
        }
        let at = i64::try_from(at)?;
        let attempts = diesel::sql_query(
            "SELECT request_id, outflow_id FROM withdrawal_attempts
             WHERE absent = 0 AND profile = ? AND pool = ? AND destination = ?
             AND ((outflow_id IS NULL AND expiry BETWEEN ? AND ?) OR outflow_id = ?)
             AND (rtrim(ic_url, '/'), lending_canister) = (
                 SELECT rtrim(ic_url, '/'), lending_canister FROM withdrawal_attempts WHERE request_id = ?
             )",
        )
        .bind::<Text, _>(key.profile.to_text())
        .bind::<Text, _>(key.pool.to_text())
        .bind::<Text, _>(destination.to_text())
        .bind::<BigInt, _>(at.saturating_sub(crate::liquidation::supply_service::CLOCK_MARGIN_SECS))
        .bind::<BigInt, _>(at.saturating_add(crate::liquidation::supply_service::WITHDRAW_LOOKBACK_SECS))
        .bind::<Text, _>(outflow)
        .bind::<Text, _>(id.to_string())
        .load::<Attempt>(&mut self.get_conn()?)?;
        let id = id.to_string();
        if attempts
            .iter()
            .any(|a| a.request_id != id && a.outflow_id.as_deref() == Some(outflow))
        {
            return Ok(WithdrawalAttribution::AssignedElsewhere);
        }
        let mut pending = attempts.iter().filter(|a| a.outflow_id.is_none());
        Ok(
            if pending.next().is_some_and(|a| a.request_id == id) && pending.next().is_none() {
                WithdrawalAttribution::Unique
            } else {
                WithdrawalAttribution::Uncertain
            },
        )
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
        load_operation(&mut *self.get_conn()?, id)
    }

    /// Returns refills that incurred a transfer fee, including deposits later refunded.
    pub(crate) fn funded_refills(&self) -> Result<Vec<SupplyOperation>> {
        diesel::sql_query(
            "SELECT state_json FROM supply_operations WHERE CASE WHEN json_valid(state_json) THEN
             json_extract(state_json, '$.request.action.Deposit.source') = 'Resupply'
             AND (json_type(state_json, '$.phase.Completed') = 'object'
                OR json_type(state_json, '$.phase.DepositRejected') = 'object'
                OR json_type(state_json, '$.phase.Refunded') = 'object'
                OR json_type(state_json, '$.phase.Crediting') = 'object'
                OR json_type(state_json, '$.phase.NeedsReview.previous.Crediting') = 'object') END ORDER BY rowid",
        )
        .load::<JsonRow>(&mut self.get_conn()?)?
        .into_iter()
        .map(JsonRow::operation)
        .collect()
    }

    /// Returns unresolved operations, oldest first.
    pub fn active_supply_operations(&self) -> Result<Vec<SupplyOperation>> {
        #[derive(QueryableByName)]
        struct ActiveRow {
            #[diesel(sql_type = Text)]
            operation_id: String,
            #[diesel(embed)]
            state: JsonRow,
        }

        let rows =
            diesel::sql_query("SELECT operation_id, state_json FROM supply_operations WHERE active = 1 ORDER BY rowid")
                .load::<ActiveRow>(&mut self.get_conn()?)?;
        Ok(rows.into_iter().filter_map(|row| match row.state.operation() {
            Ok(operation) if operation.request.id == row.operation_id => Some(operation),
            _ => {
                tracing::error!(operation_id = %row.operation_id, "Cannot read active supply operation, keeping its reservation");
                None
            }
        }).collect())
    }

    /// Returns true while a manual operation keeps the pool reserved.
    pub fn supply_pool_busy(&self, pool: Principal) -> Result<bool> {
        let mut conn = self.get_conn()?;
        supply_pool_is_owned(&mut conn, pool)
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
        self.get_conn()?.immediate_transaction(|conn| {
            if let Some(saved) = load_operation(conn, &operation.request.id)? {
                if saved.request != operation.request {
                    return Err(SupplyError::Invalid("operation id belongs to another request".into()).into());
                }
                return Ok(saved);
            }
            if supply_pool_is_owned(conn, operation.request.pool)? {
                return Err(SupplyError::Busy.into());
            }
            if operation.request.action.uses_trader() {
                trader::ensure_idle(conn, None)?;
            }
            insert_operation(conn, &operation)?;
            Ok(operation)
        })
    }

    /// Saves the current phase and updates pool reservation through the journal index.
    pub fn save_supply_operation(&self, operation: &SupplyOperation) -> Result<()> {
        self.save_checked_operation(operation, None)
    }

    pub(crate) fn save_withdrawal(
        &self,
        operation: &SupplyOperation,
        before: &supply_reservations::SupplyCheckpoint,
    ) -> Result<()> {
        self.save_checked_operation(operation, Some(before))
    }

    fn save_checked_operation(
        &self,
        operation: &SupplyOperation,
        before: Option<&supply_reservations::SupplyCheckpoint>,
    ) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let saved = diesel::sql_query("SELECT state_json FROM supply_operations WHERE operation_id = ?")
                .bind::<Text, _>(&operation.request.id)
                .get_result::<JsonRow>(conn)?
                .operation()?;
            anyhow::ensure!(saved.request == operation.request, "saved supply request changed");
            if let SupplyPhase::Accepted { withdrawal } = &saved.phase {
                anyhow::ensure!(
                    matches!(&operation.phase, SupplyPhase::Accepted { withdrawal: repeated } if repeated == withdrawal),
                    "cannot replace an accepted withdrawal"
                );
                return Ok(());
            }
            if saved.request.action == SupplyAction::Withdraw && matches!(saved.phase, SupplyPhase::Rejected { .. }) {
                anyhow::ensure!(matches!(operation.phase, SupplyPhase::Rejected { .. }), "cannot reopen a rejected withdrawal");
                return Ok(());
            }
            if matches!(saved.effective_phase(), SupplyPhase::Withdrawing { .. })
                && matches!(operation.phase, SupplyPhase::Rejected { .. })
                && let Some(id) = saved.withdrawal_ingress
            {
                anyhow::ensure!(operation.withdrawal_ingress == Some(id), "withdrawal request changed");
                recovery::record_absence(conn, id)?;
            }
            if let SupplyPhase::Accepted { withdrawal } = &operation.phase {
                recovery::record_manual(conn, &saved, operation, withdrawal)?;
            }
            if let SupplyPhase::Completed { receipt } = &saved.phase {
                anyhow::ensure!(
                    matches!(&operation.phase, SupplyPhase::Completed { receipt: repeated } if repeated == receipt),
                    "cannot replace a completed supply receipt"
                );
                return Ok(());
            }
            if saved.request.action.uses_resupply() && !saved.active() {
                anyhow::ensure!(!operation.active(), "cannot reopen a finished refill");
                return Ok(());
            }
            let mut stored = operation.clone();
            if let Some(wallet) = deposit_wallet(operation)
                && (deposit_wallet(&saved) != Some(wallet) || deposit_ledger(&saved) != deposit_ledger(operation))
            {
                check_deposit(conn, operation)?;
            }
            supply_reservations::reserve_withdrawal(conn, &saved, operation, before)?;
            stored.transfer_ingress = saved.transfer_ingress.or(operation.transfer_ingress);
            diesel::sql_query("UPDATE supply_operations SET active = ?, state_json = ? WHERE operation_id = ?")
                .bind::<Integer, _>(i32::from(operation.active()))
                .bind::<Text, _>(serde_json::to_string(&stored)?)
                .bind::<Text, _>(&operation.request.id)
                .execute(conn)?;
            Ok(())
        })
    }

    /// Returns true while any liquidation may still debit or credit the pool's shares.
    pub fn pending_supply_share_change(&self, pool: Principal) -> Result<bool> {
        let mut conn = self.get_conn()?;
        pending_liquidations_reserve_pool(&mut conn, pool)
    }
}

/// Checks the signed wallet and fee-inclusive charge inside the admission transaction.
pub(super) fn check_deposit(conn: &mut SqliteConnection, operation: &SupplyOperation) -> Result<Nat> {
    let wallet = deposit_wallet(operation).ok_or_else(|| anyhow::anyhow!("missing deposit wallet"))?;
    if matches!(wallet, Wallet::Trader(_)) {
        trader::ensure_idle(conn, Some(&operation.request.id))?;
    }
    let ledger = deposit_ledger(operation).ok_or_else(|| anyhow::anyhow!("missing deposit ledger"))?;
    let funds = operation
        .wallet_funds
        .as_ref()
        .ok_or(main_transfers::WalletHold::Unverified(ledger))?;
    let required = main_transfers::deposit_debit(operation, ledger)?;
    let current = main_transfers::obligations(conn, wallet, ledger)?;
    funds.check(wallet, ledger, &current, &required)?;
    Ok(required)
}

/// Returns the source of a prepared transfer until the ledger confirms or rejects it.
fn deposit_wallet(operation: &SupplyOperation) -> Option<Wallet> {
    let SupplyPhase::Funding { source_account, .. } = operation.effective_phase() else {
        return None;
    };
    let wallet = match operation.request.action {
        SupplyAction::Deposit {
            source: SupplyWallet::Main,
            ..
        } => Wallet::Main(operation.owner),
        SupplyAction::Deposit {
            source: SupplyWallet::Resupply,
            ..
        } => Wallet::Resupply(source_account.owner),
        SupplyAction::Deposit {
            source: SupplyWallet::Trader,
            ..
        } => Wallet::Trader(source_account.owner),
        _ => return None,
    };
    Some(wallet)
}

fn deposit_ledger(operation: &SupplyOperation) -> Option<Principal> {
    ledger_of(operation.token.as_ref()?).ok()
}

pub(super) fn pending_deposits(
    conn: &mut SqliteConnection,
    wallet: Wallet,
    ledger: Principal,
) -> Result<Vec<SupplyOperation>> {
    let rows = diesel::sql_query("SELECT state_json FROM supply_operations WHERE active = 1").load::<JsonRow>(conn)?;
    let mut pending = Vec::new();
    for row in rows {
        let op = match serde_json::from_str::<SupplyOperation>(&row.state_json) {
            Ok(op) => op,
            Err(error) => {
                let state: serde_json::Value = serde_json::from_str(&row.state_json)?;
                let other_ledger = state
                    .pointer("/token/Icp/ledger")
                    .and_then(|value| value.as_str())
                    .and_then(|raw| Principal::from_text(raw).ok())
                    .is_some_and(|other| other != ledger);
                let action = state
                    .pointer("/request/action")
                    .and_then(|value| serde_json::from_value::<SupplyAction>(value.clone()).ok());
                let other_source = match action {
                    Some(SupplyAction::Withdraw) => true,
                    Some(SupplyAction::Deposit { source, .. }) => !matches!(
                        (source, wallet),
                        (SupplyWallet::Main, Wallet::Main(_))
                            | (SupplyWallet::Resupply, Wallet::Resupply(_))
                            | (SupplyWallet::Trader, Wallet::Trader(_))
                    ),
                    None => false,
                };
                if other_ledger || other_source {
                    continue;
                }
                return Err(error.into());
            }
        };
        if deposit_wallet(&op) == Some(wallet)
            && deposit_ledger(&op).ok_or(main_transfers::WalletHold::Unverified(ledger))? == ledger
        {
            pending.push(op);
        }
    }
    Ok(pending)
}

fn load_operation(conn: &mut SqliteConnection, id: &str) -> Result<Option<SupplyOperation>> {
    diesel::sql_query("SELECT state_json FROM supply_operations WHERE operation_id = ?")
        .bind::<Text, _>(id)
        .get_result::<JsonRow>(conn)
        .optional()?
        .map(JsonRow::operation)
        .transpose()
}

pub(super) fn insert_operation(conn: &mut SqliteConnection, operation: &SupplyOperation) -> Result<()> {
    diesel::sql_query("INSERT INTO supply_operations(operation_id, pool, active, state_json) VALUES (?, ?, 1, ?)")
        .bind::<Text, _>(&operation.request.id)
        .bind::<Text, _>(operation.request.pool.to_text())
        .bind::<Text, _>(serde_json::to_string(operation)?)
        .execute(conn)?;
    Ok(())
}

pub(super) fn supply_pool_is_owned(conn: &mut SqliteConnection, pool: Principal) -> Result<bool> {
    let active = diesel::sql_query(format!(
        "SELECT COUNT(*) AS count FROM supply_operations WHERE pool = ? AND {SUPPLY_POOL_RESERVATION}"
    ))
    .bind::<Text, _>(pool.to_text())
    .get_result::<CountRow>(conn)?;
    Ok(active.count != 0)
}

/// Sums withdrawals that can still burn shares, including those parked for review.
pub(super) fn manual_claims(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<Nat> {
    let mut total = Nat::from(0u8);
    for row in diesel::sql_query("SELECT state_json FROM supply_operations WHERE pool = ? AND active = 1")
        .bind::<Text, _>(key.pool.to_text())
        .load::<JsonRow>(conn)?
    {
        let op = row.operation()?;
        let phase = op.effective_phase();
        if matches!(phase, SupplyPhase::Withdrawing { profile, .. } if *profile == key.profile) {
            let (_, shares) = op
                .withdrawal_claim
                .filter(|(owner, shares)| *owner == key.profile && shares != &0u8)
                .ok_or(supply_reservations::SupplyJournalBlock::InvalidWithdrawalClaim { position: key })?;
            total += shares;
        }
    }
    Ok(total)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HoldingScope {
    NoShares,
    Shares { pool: Principal, profile: Principal },
}

pub(super) fn record_holding_scope(
    conn: &mut SqliteConnection,
    id: &str,
    scope: HoldingScope,
    evidence: Option<&str>,
) -> Result<()> {
    let (pool, profile) = match scope {
        HoldingScope::NoShares => (None, None),
        HoldingScope::Shares { pool, profile } => (Some(pool.to_text()), Some(profile.to_text())),
    };
    diesel::sql_query(
        "INSERT INTO liquidation_holding_scope (liq_id, pool, profile, evidence, recorded_at) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT(liq_id) DO NOTHING",
    )
    .bind::<Text, _>(id)
    .bind::<Nullable<Text>, _>(pool)
    .bind::<Nullable<Text>, _>(profile)
    .bind::<Nullable<Text>, _>(evidence)
    .bind::<Nullable<BigInt>, _>(evidence.map(|_| crate::utils::now_ts()))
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
            record_holding_scope(conn, id, scope, Some(evidence))
        })
    }

    pub(crate) fn record_holding_scope(&self, id: &str, scope: HoldingScope) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        record_holding_scope(&mut conn, id, scope, None)
    }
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

/// Reserves exact shares when known or bounds the remaining value of an earlier holding.
/// Bounds shares by their rounded-down native value because Lending's index starts at one and never decreases.
fn reserved_collateral(holding: ShareHolding, receipt: &ExecutionReceipt) -> Option<Nat> {
    if let Some(shares) = holding.earmarked_shares {
        return Some(shares);
    }
    let request = &receipt.request.liquidation;
    let result = receipt.liquidation_result.as_ref()?;
    let value = if holding.previous_proceeds.is_some() {
        result.amounts.share_payout_native()
    } else {
        result.amounts.collateral_received_as_shares_native.clone()?
    };
    if request.collateral_pool_id != holding.pool
        || request.collateral_share_receiver != Some(holding.profile)
        || result.collateral_share_receiver != Some(holding.profile)
        || value != holding.seized
        || holding.debit_pending()
    {
        return None;
    }
    if holding.previous_proceeds.is_some() && holding.withdrawn != 0u8 {
        return Some(holding.remaining());
    }
    (holding.open.is_none() && holding.withdrawn == 0u8).then_some(holding.seized)
}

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
                let Some(shares) = reserved_collateral(holding, &meta.receipt) else {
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
