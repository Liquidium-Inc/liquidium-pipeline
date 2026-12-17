use anyhow::{Context, Result, ensure};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{BigInt, Integer, Nullable, Text},
};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use serde::{Deserialize, Serialize};

use crate::{
    liquidation::{
        share_position_adapter::ledger_of,
        supply_service::{SupplyAction, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet},
    },
    utils::nat_saturating_sub,
};

use super::{LiqMetaWrapper, ResultStatus, now_secs, sqlite::SqliteWalStore, supply_records::supply_pool_is_owned};

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DebtProceeds {
    pub profile: Principal,
    pub pool: Principal,
    pub owner: Principal,
    pub token: ChainToken,
    pub received: Nat,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ResupplyDeposit {
    pub liquidation_id: String,
    pub proceeds: DebtProceeds,
}

#[derive(QueryableByName)]
struct ProceedsRow {
    #[diesel(sql_type = Text)]
    liq_id: String,
    #[diesel(sql_type = Text)]
    operation_id: String,
    #[diesel(sql_type = Text)]
    proceeds_json: String,
}

#[derive(QueryableByName)]
struct QueuedResupply {
    #[diesel(sql_type = BigInt)]
    cursor: i64,
    #[diesel(embed)]
    proceeds: ProceedsRow,
}

impl SqliteWalStore {
    pub(super) fn finish_and_enqueue_resupply(&self, liq_id: &str, proceeds: DebtProceeds) -> Result<()> {
        self.ensure_writable()?;
        let ledger = ledger_of(&proceeds.token).map_err(anyhow::Error::msg)?;
        let amount = nat_saturating_sub(&proceeds.received, &proceeds.token.fee());
        let active = amount > proceeds.token.fee();
        self.get_conn()?.immediate_transaction(|conn| {
            let record = diesel::sql_query("SELECT liq_id, operation_id, proceeds_json FROM liquidation_resupply WHERE liq_id = ?")
                .bind::<Text, _>(liq_id)
                .get_result::<ProceedsRow>(conn).optional()?;
            if let Some(record) = record {
                let saved: DebtProceeds = serde_json::from_str(&record.proceeds_json)?;
                ensure!(saved == proceeds, "resupply proceeds changed for liquidation {liq_id}");
                return Ok(());
            }
            let changed = diesel::sql_query(
                "UPDATE liquidation_results SET status = ?, error_count = 0, last_error = NULL, updated_at = ? WHERE liq_id = ?",
            ).bind::<Integer, _>(ResultStatus::Succeeded as i32)
                .bind::<BigInt, _>(now_secs()).bind::<Text, _>(liq_id).execute(conn)?;
            ensure!(changed == 1, "liquidation {liq_id} is missing");
            super::main_wallet::capacity::changed(conn, ledger)?;
            diesel::sql_query(
                "INSERT INTO liquidation_resupply (liq_id, operation_id, ledger, active, proceeds_json) VALUES (?, ?, ?, ?, ?)",
            ).bind::<Text, _>(liq_id).bind::<Text, _>(uuid::Uuid::new_v4().to_string())
                .bind::<Text, _>(ledger.to_text()).bind::<Integer, _>(i32::from(active))
                .bind::<Text, _>(serde_json::to_string(&proceeds)?).execute(conn)?;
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
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "SELECT resupply.rowid AS cursor, resupply.liq_id, resupply.operation_id, resupply.proceeds_json FROM liquidation_resupply AS resupply \
             LEFT JOIN supply_operations AS operation USING (operation_id) WHERE resupply.active = 1 \
             AND operation.operation_id IS NULL AND resupply.rowid > ? ORDER BY resupply.rowid LIMIT 100",
        ).bind::<BigInt, _>(cursor).load::<QueuedResupply>(&mut conn)?.into_iter().map(|row| Ok((row.cursor, ResupplyDeposit {
            liquidation_id: row.proceeds.liq_id,
            proceeds: serde_json::from_str(&row.proceeds.proceeds_json)?,
        }))).collect()
    }

    /// Creates the fixed supply operation once its pool is available.
    pub(crate) fn start_resupply(&self, deposit: ResupplyDeposit, lending: Principal, ic_url: &str) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            if supply_pool_is_owned(conn, deposit.proceeds.pool)? {
                return Ok(());
            }
            let row = diesel::sql_query(
                "SELECT liq_id, operation_id, proceeds_json FROM liquidation_resupply WHERE liq_id = ? AND active = 1",
            )
            .bind::<Text, _>(&deposit.liquidation_id)
            .get_result::<ProceedsRow>(conn)
            .optional()?;
            let Some(row) = row else {
                return Ok(());
            };
            let proceeds: DebtProceeds = serde_json::from_str(&row.proceeds_json)?;
            ensure!(
                deposit.proceeds == proceeds,
                "resupply proceeds changed before scheduling"
            );
            let request = SupplyRequest {
                id: row.operation_id,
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

    pub(crate) fn wallet_funding_is_held(&self, ledger: Principal) -> Result<bool> {
        self.get_conn()?.transaction(|conn| {
            let withdrawal = table_exists(conn, "main_wallet_withdrawals")?
                && super::main_wallet::main_withdrawal_pending(conn, ledger)?;
            let resupply = table_exists(conn, "liquidation_resupply")? && wallet_has_reserved_proceeds(conn, ledger)?;
            Ok(withdrawal || resupply)
        })
    }

    pub(crate) fn reserved_resupply_proceeds(
        &self,
        ledger: Principal,
        owner: Principal,
        except_operation: Option<&str>,
    ) -> Result<Nat> {
        let mut conn = self.get_conn()?;
        if !table_exists(&mut conn, "liquidation_resupply")? {
            return Ok(Nat::from(0u8));
        }
        reserved_proceeds(&mut conn, ledger, owner, except_operation)
    }
}

/// Checks which reservations exist in an older read-only journal.
pub(super) fn table_exists(conn: &mut SqliteConnection, name: &str) -> Result<bool> {
    #[derive(QueryableByName)]
    struct Table {
        #[diesel(sql_type = Text)]
        name: String,
    }

    Ok(
        diesel::sql_query("SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind::<Text, _>(name)
            .get_result::<Table>(conn)
            .optional()?
            .is_some_and(|table| table.name == name),
    )
}

pub(super) fn wallet_has_reserved_proceeds(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(wallet_receipt_pending(conn, ledger)? || wallet_proceeds(conn, ledger, None, None)? != 0u8)
}

/// Protects debt tokens that can arrive in Main before a refill is queued.
pub(super) fn wallet_receipt_pending(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(wallet_receipt_bound(conn, ledger)?.is_none_or(|amount| amount != 0u8))
}

/// Returns the most a pending liquidation can pay into Main, or None for unknown proceeds.
pub(super) fn wallet_receipt_bound(conn: &mut SqliteConnection, ledger: Principal) -> Result<Option<Nat>> {
    #[derive(QueryableByName)]
    struct PendingReceipt {
        #[diesel(sql_type = Text)]
        request_json: String,
        #[diesel(sql_type = Nullable<Text>)]
        receipt_json: Option<String>,
    }

    let mut limit = Nat::default();
    let rows = diesel::sql_query(
        "SELECT COALESCE(admission.request_json, intent.request_json) AS request_json, intent.receipt_json FROM liquidation_intents AS intent
         JOIN liquidation_supply_ingress AS ingress ON ingress.intent_id = intent.intent_id
         LEFT JOIN liquidation_admission AS admission ON admission.intent_id = intent.intent_id
         LEFT JOIN liquidation_results AS result ON result.liq_id = intent.liquidation_id
         WHERE intent.status IN (?, ?) OR (intent.status = ? AND result.status IS NOT ? AND result.status IS NOT ?)",
    )
    .bind::<Integer, _>(super::LiquidationIntentStatus::Submitting as i32)
    .bind::<Integer, _>(super::LiquidationIntentStatus::Ambiguous as i32)
    .bind::<Integer, _>(super::LiquidationIntentStatus::Accepted as i32)
    .bind::<Integer, _>(ResultStatus::Succeeded as i32)
    .bind::<Integer, _>(ResultStatus::FailedPermanent as i32)
    .load::<PendingReceipt>(conn)?;
    for row in rows {
        let request: crate::executors::executor::ExecutorRequest = serde_json::from_str(&row.request_json)?;
        let debt = request.debt_asset.asset_id();
        let pays_main = match &request.swap_args {
            Some(swap) => swap.receive_asset == debt && swap.receive_address.is_some(),
            None => request.collateral_asset.asset_id() == debt,
        };
        if pays_main && ledger_of(&request.debt_asset).ok() == Some(ledger) {
            if request.swap_args.is_some() {
                return Ok(None);
            }
            let Some(receipt) = row.receipt_json else {
                return Ok(None);
            };
            let receipt: crate::stages::executor::ExecutionReceipt = serde_json::from_str(&receipt)?;
            let Some(result) = receipt.liquidation_result else {
                return Ok(None);
            };
            let amounts = result.amounts;
            let upper = amounts
                .collateral_received_as_shares_native
                .unwrap_or_default()
                .max(amounts.collateral_received);
            if upper == 0u8 {
                return Ok(None);
            }
            limit += upper;
        }
    }
    Ok(Some(limit))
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
        operation_id: String,
        #[diesel(sql_type = Text)]
        proceeds_json: String,
        #[diesel(sql_type = Nullable<Text>)]
        state_json: Option<String>,
    }
    let rows = diesel::sql_query(
        "SELECT resupply.operation_id, resupply.proceeds_json, operation.state_json \
        FROM liquidation_resupply AS resupply LEFT JOIN supply_operations AS operation USING (operation_id) \
        WHERE resupply.ledger = ? AND resupply.active = 1",
    )
    .bind::<Text, _>(ledger.to_text())
    .load::<WalletReservation>(conn)?;
    let mut reserved = Nat::from(0u8);
    for row in rows {
        if except_operation == Some(row.operation_id.as_str()) {
            continue;
        }
        let proceeds: DebtProceeds = serde_json::from_str(&row.proceeds_json)?;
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

pub(super) fn finish_resupply(
    conn: &mut SqliteConnection,
    deposit: &ResupplyDeposit,
    operation_id: &str,
    fees: Option<Nat>,
) -> Result<()> {
    let changed = diesel::sql_query(
        "UPDATE liquidation_resupply SET active = 0 WHERE liq_id = ? AND operation_id = ? AND active = 1",
    )
    .bind::<Text, _>(&deposit.liquidation_id)
    .bind::<Text, _>(operation_id)
    .execute(conn)?;
    if changed == 0 {
        return Ok(());
    }
    let Some(fees) = fees else {
        return Ok(());
    };
    #[derive(QueryableByName)]
    struct Metadata {
        #[diesel(sql_type = Text)]
        meta_json: String,
    }
    let row = diesel::sql_query("SELECT meta_json FROM liquidation_results WHERE liq_id = ?")
        .bind::<Text, _>(&deposit.liquidation_id)
        .get_result::<Metadata>(conn)?;
    let mut meta: LiqMetaWrapper = serde_json::from_str(&row.meta_json)?;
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
    conn.batch_execute(
        "CREATE TABLE IF NOT EXISTS liquidation_resupply ( \
         liq_id TEXT PRIMARY KEY NOT NULL REFERENCES liquidation_results(liq_id), operation_id TEXT UNIQUE NOT NULL, \
         ledger TEXT NOT NULL, active INTEGER NOT NULL CHECK (active IN (0, 1)), proceeds_json TEXT NOT NULL); \
         CREATE INDEX IF NOT EXISTS idx_liquidation_resupply_ledger ON liquidation_resupply (ledger) WHERE active = 1;",
    )?;
    Ok(())
}
