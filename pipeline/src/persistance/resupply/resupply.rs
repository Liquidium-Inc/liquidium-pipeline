use anyhow::{Context, Result, ensure};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{BigInt, Integer, Nullable, Text},
};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use serde::{Deserialize, Serialize};

use crate::liquidation::{
    share_position_adapter::ledger_of,
    supply_service::{SupplyAction, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet},
};

use super::{LiqMetaWrapper, ResultStatus, now_secs, sqlite::SqliteWalStore, supply_records::supply_pool_is_owned};

mod credits;

#[cfg(test)]
#[path = "tests/persistence.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DebtProceeds {
    pub profile: Principal,
    pub pool: Principal,
    pub owner: Principal,
    pub token: ChainToken,
    pub received: Nat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ResupplyDeposit {
    pub liquidation_id: String,
    pub proceeds: DebtProceeds,
}

#[derive(Serialize, Deserialize)]
struct Refill {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    credits: Vec<credits::Credit>,
    operation_id: Option<String>,
    proceeds: DebtProceeds,
}

#[derive(QueryableByName)]
struct SavedRefill {
    #[diesel(sql_type = Text)]
    resupply_json: String,
}

fn saved_refill(conn: &mut SqliteConnection, liq_id: &str) -> Result<Option<Refill>> {
    diesel::sql_query("SELECT resupply_json FROM liquidation_results WHERE liq_id = ? AND resupply_json IS NOT NULL")
        .bind::<Text, _>(liq_id)
        .get_result::<SavedRefill>(conn)
        .optional()?
        .map(|row| serde_json::from_str(&row.resupply_json).map_err(Into::into))
        .transpose()
}

impl SqliteWalStore {
    /// Saves the confirmed proceeds and the refill ID with the successful result.
    pub(super) fn finish_and_enqueue_resupply(&self, liq_id: &str, proceeds: DebtProceeds) -> Result<()> {
        self.ensure_writable()?;
        ledger_of(&proceeds.token).map_err(anyhow::Error::msg)?;
        self.get_conn()?.immediate_transaction(|conn| {
            if let Some(record) = saved_refill(conn, liq_id)? {
                ensure!(
                    record.proceeds == proceeds,
                    "resupply proceeds changed for liquidation {liq_id}"
                );
                return Ok(());
            }
            let covers_fees = proceeds.received > proceeds.token.fee() * 2u8;
            let meta = saved_metadata(conn, liq_id)?;
            let refill = Refill {
                credits: credits::settled_credits(conn, liq_id, &meta, &proceeds)?,
                operation_id: covers_fees.then(|| uuid::Uuid::new_v4().to_string()),
                proceeds,
            };
            let changed = diesel::sql_query(
                "UPDATE liquidation_results SET status = ?, error_count = 0, last_error = NULL,
                 updated_at = ?, resupply_json = ? WHERE liq_id = ?",
            )
            .bind::<Integer, _>(ResultStatus::Succeeded as i32)
            .bind::<BigInt, _>(now_secs())
            .bind::<Text, _>(serde_json::to_string(&refill)?)
            .bind::<Text, _>(liq_id)
            .execute(conn)?;
            ensure!(changed == 1, "liquidation {liq_id} is missing");
            Ok(())
        })
    }

    /// Returns pending refills that do not yet have a supply operation.
    #[cfg(test)]
    pub(crate) fn queued_resupply(&self) -> Result<Vec<ResupplyDeposit>> {
        Ok(self
            .queued_resupply_after(0)?
            .into_iter()
            .map(|(_, deposit)| deposit)
            .collect())
    }

    /// Reads one page so a blocked refill cannot hide later work on other pools.
    pub(crate) fn queued_resupply_after(&self, cursor: i64) -> Result<Vec<(i64, ResupplyDeposit)>> {
        #[derive(QueryableByName)]
        struct Queued {
            #[diesel(sql_type = BigInt)]
            cursor: i64,
            #[diesel(sql_type = Text)]
            liq_id: String,
            #[diesel(sql_type = Text)]
            resupply_json: String,
        }
        diesel::sql_query(
            "SELECT rowid AS cursor, liq_id, resupply_json FROM liquidation_results
             WHERE rowid > ? AND resupply_json IS NOT NULL AND json_extract(resupply_json, '$.operation_id') IS NOT NULL
             AND NOT EXISTS (SELECT 1 FROM supply_operations WHERE operation_id = json_extract(resupply_json, '$.operation_id'))
             ORDER BY rowid LIMIT 100",
        )
        .bind::<BigInt, _>(cursor)
        .load::<Queued>(&mut self.get_conn()?)?
        .into_iter()
        .map(|row| {
            let refill: Refill = serde_json::from_str(&row.resupply_json)?;
            Ok((row.cursor, ResupplyDeposit { liquidation_id: row.liq_id, proceeds: refill.proceeds }))
        })
        .collect()
    }

    /// Creates the fixed supply operation once its pool is available.
    pub(crate) fn start_resupply(&self, deposit: ResupplyDeposit, lending: Principal, ic_url: &str) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            if supply_pool_is_owned(conn, deposit.proceeds.pool)? {
                return Ok(());
            }
            let Some(Refill {
                operation_id: Some(id),
                proceeds,
                ..
            }) = saved_refill(conn, &deposit.liquidation_id)?
            else {
                return Ok(());
            };
            ensure!(
                deposit.proceeds == proceeds,
                "resupply proceeds changed before scheduling"
            );
            let request = SupplyRequest {
                id,
                pool: proceeds.pool,
                action: SupplyAction::Deposit {
                    source: SupplyWallet::Main,
                },
                amount: liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount::from_raw(
                    proceeds.token.clone(),
                    proceeds.received.clone(),
                )
                .formatted(),
            };
            let mut operation = SupplyOperation::new(request, proceeds.owner, lending, ic_url.to_owned());
            operation.resupply = Some(deposit);
            diesel::sql_query(
                "INSERT INTO supply_operations(operation_id, pool, active, state_json) VALUES (?, ?, 1, ?) \
                 ON CONFLICT(operation_id) DO NOTHING",
            )
            .bind::<Text, _>(&operation.request.id)
            .bind::<Text, _>(operation.request.pool.to_text())
            .bind::<Text, _>(serde_json::to_string(&operation)?)
            .execute(conn)?;
            Ok(())
        })
    }

    pub(crate) fn reserved_resupply_proceeds(
        &self,
        ledger: Principal,
        owner: Principal,
        except_operation: Option<&str>,
    ) -> Result<Nat> {
        let mut conn = self.get_conn()?;
        if !has_refill_column(&mut conn)? {
            return Ok(Nat::from(0u8));
        }
        reserved_proceeds(&mut conn, ledger, owner, except_operation)
    }
}

/// Supports read-only access before a writable startup upgrades the journal.
fn has_refill_column(conn: &mut SqliteConnection) -> Result<bool> {
    #[derive(QueryableByName)]
    struct Column {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        present: bool,
    }
    Ok(diesel::sql_query(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('liquidation_results') WHERE name = 'resupply_json') AS present",
    )
    .get_result::<Column>(conn)?
    .present)
}

pub(super) fn wallet_has_reserved_proceeds(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(wallet_receipt_pending(conn, ledger)? || wallet_proceeds(conn, ledger, None, None)? != 0u8)
}

/// Protects debt tokens that can arrive in Main before a refill is queued.
pub(super) fn wallet_receipt_pending(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(wallet_receipt_bound(conn, ledger)? != PendingCredit::Bounded(Nat::default()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PendingCredit {
    Bounded(Nat),
    UnknownSince(i64),
}

/// Returns the credit limit or the start of the earliest outstanding receipt.
pub(super) fn wallet_receipt_bound(conn: &mut SqliteConnection, ledger: Principal) -> Result<PendingCredit> {
    #[derive(QueryableByName)]
    struct PendingReceipt {
        #[diesel(sql_type = Nullable<Text>)]
        scope_json: Option<String>,
        #[diesel(sql_type = BigInt)]
        credit_since: i64,
        #[diesel(sql_type = Text)]
        request_json: String,
        #[diesel(sql_type = Nullable<Text>)]
        receipt_json: Option<String>,
    }

    let mut limit = Nat::default();
    let mut earliest = i64::MAX;
    let rows = diesel::sql_query(
        "SELECT intent.scope_json, intent.request_json, intent.receipt_json,
                COALESCE(json_extract(intent.scope_json, '$.swap_started_at'), intent.created_at) AS credit_since
         FROM liquidation_intents AS intent
         LEFT JOIN liquidation_results AS result ON result.liq_id = intent.liquidation_id
         WHERE json_type(intent.scope_json, '$.supply_ingress') = 'object'
         AND (json_extract(intent.scope_json, '$.proceeds') IS NOT 'Swap'
              OR json_type(intent.scope_json, '$.swap_started_at') = 'integer')
         AND (intent.status IN (?, ?) OR (intent.status = ? AND result.status IS NOT ? AND result.status IS NOT ?))
         ORDER BY credit_since",
    )
    .bind::<Integer, _>(super::LiquidationIntentStatus::Submitting as i32)
    .bind::<Integer, _>(super::LiquidationIntentStatus::Ambiguous as i32)
    .bind::<Integer, _>(super::LiquidationIntentStatus::Accepted as i32)
    .bind::<Integer, _>(ResultStatus::Succeeded as i32)
    .bind::<Integer, _>(ResultStatus::FailedPermanent as i32)
    .load::<PendingReceipt>(conn)?;
    for row in rows {
        use super::liquidation_intake::{IntentScope, MainProceeds};
        let scope = IntentScope::decode(row.scope_json.as_deref(), &row.request_json)?;
        if !matches!(scope.proceeds, MainProceeds::None) && scope.ledger == Some(ledger) {
            earliest = earliest.min(row.credit_since);
            if matches!(scope.proceeds, MainProceeds::Swap) {
                return Ok(PendingCredit::UnknownSince(earliest));
            }
            let Some(receipt) = row.receipt_json else {
                return Ok(PendingCredit::UnknownSince(earliest));
            };
            let receipt: crate::stages::executor::ExecutionReceipt = serde_json::from_str(&receipt)?;
            let Some(result) = receipt.liquidation_result else {
                return Ok(PendingCredit::UnknownSince(earliest));
            };
            let amounts = result.amounts;
            let upper = amounts
                .collateral_received_as_shares_native
                .unwrap_or_default()
                .max(amounts.collateral_received);
            if upper == 0u8 {
                return Ok(PendingCredit::UnknownSince(earliest));
            }
            limit += upper;
        }
    }
    Ok(PendingCredit::Bounded(limit))
}

pub(super) fn reserved_proceeds(
    conn: &mut SqliteConnection,
    ledger: Principal,
    owner: Principal,
    except_operation: Option<&str>,
) -> Result<Nat> {
    wallet_proceeds(conn, ledger, Some(owner), except_operation)
}

fn wallet_proceeds(
    conn: &mut SqliteConnection,
    ledger: Principal,
    owner: Option<Principal>,
    except_operation: Option<&str>,
) -> Result<Nat> {
    #[derive(QueryableByName)]
    struct WalletReservation {
        #[diesel(sql_type = Text)]
        resupply_json: String,
        #[diesel(sql_type = Nullable<Text>)]
        state_json: Option<String>,
    }
    let rows = diesel::sql_query(
        "SELECT resupply_json, operation.state_json FROM liquidation_results
         LEFT JOIN supply_operations operation ON operation.operation_id = json_extract(resupply_json, '$.operation_id')
         WHERE resupply_json IS NOT NULL AND json_extract(resupply_json, '$.operation_id') IS NOT NULL
         AND json_extract(resupply_json, '$.proceeds.token.Icp.ledger') = ? AND operation.active IS NOT 0",
    )
    .bind::<Text, _>(ledger.to_text())
    .load::<WalletReservation>(conn)?;
    let mut reserved = Nat::from(0u8);
    for row in rows {
        let Refill {
            operation_id, proceeds, ..
        } = serde_json::from_str(&row.resupply_json)?;
        if except_operation == operation_id.as_deref() {
            continue;
        }
        if owner.is_some_and(|owner| owner != proceeds.owner) {
            continue;
        }
        if let Some(state) = row.state_json {
            let operation: SupplyOperation = serde_json::from_str(&state)?;
            let phase = match &operation.phase {
                SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
                phase => phase,
            };
            // Releases wallet funds once the ledger transfer lands. The pool guard still protects share credit.
            if matches!(phase, SupplyPhase::Crediting { .. }) {
                continue;
            }
            if let Some(amount) = operation.resupply_wallet_debit {
                reserved += amount;
                continue;
            }
        }
        reserved += proceeds.received;
    }
    Ok(reserved)
}

fn saved_metadata(conn: &mut SqliteConnection, liq_id: &str) -> Result<LiqMetaWrapper> {
    #[derive(QueryableByName)]
    struct Metadata {
        #[diesel(sql_type = Text)]
        meta_json: String,
    }
    let row = diesel::sql_query("SELECT meta_json FROM liquidation_results WHERE liq_id = ?")
        .bind::<Text, _>(liq_id)
        .get_result::<Metadata>(conn)?;
    Ok(serde_json::from_str(&row.meta_json)?)
}

pub(super) fn finish_resupply(conn: &mut SqliteConnection, deposit: &ResupplyDeposit, fees: Nat) -> Result<()> {
    let mut meta = saved_metadata(conn, &deposit.liquidation_id)?;
    if let Some(snapshot) = meta.profit_snapshot.as_mut()
        && let Some(realized) = snapshot.realized_profit_raw.as_mut()
    {
        let previous = realized.parse::<candid::Int>().context("decode realized profit")?;
        *realized = (previous.0 - candid::Int::from(fees).0).to_string();
        snapshot.updated_at = now_secs();
        diesel::sql_query("UPDATE liquidation_results SET meta_json = ?, updated_at = ? WHERE liq_id = ?")
            .bind::<Text, _>(serde_json::to_string(&meta)?)
            .bind::<BigInt, _>(now_secs())
            .bind::<Text, _>(&deposit.liquidation_id)
            .execute(conn)?;
    }
    Ok(())
}

pub(super) fn initialize_schema(conn: &mut SqliteConnection) -> Result<()> {
    if !has_refill_column(conn)? {
        conn.batch_execute("ALTER TABLE liquidation_results ADD COLUMN resupply_json TEXT")?;
    }
    conn.batch_execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_refill_operation
         ON liquidation_results(json_extract(resupply_json, '$.operation_id')) WHERE resupply_json IS NOT NULL;",
    )?;
    Ok(())
}
