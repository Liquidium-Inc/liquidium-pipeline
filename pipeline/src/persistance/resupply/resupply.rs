use anyhow::{Context, Result, ensure};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{BigInt, Integer, Text},
};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use serde::{Deserialize, Serialize};

use crate::{
    liquidation::{
        share_position_adapter::ledger_of,
        supply_service::{SupplyAction, SupplyOperation, SupplyRequest, SupplyWallet},
    },
    utils::nat_saturating_sub,
};

use super::{
    LiqMetaWrapper, ResultStatus, liquidation_intake::open_intents, now_secs, sqlite::SqliteWalStore,
    supply_records::supply_pool_is_owned,
};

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
            diesel::sql_query(
                "INSERT INTO liquidation_resupply (liq_id, operation_id, ledger, active, proceeds_json) VALUES (?, ?, ?, ?, ?)",
            ).bind::<Text, _>(liq_id).bind::<Text, _>(uuid::Uuid::new_v4().to_string())
                .bind::<Text, _>(ledger.to_text()).bind::<Integer, _>(i32::from(active))
                .bind::<Text, _>(serde_json::to_string(&proceeds)?).execute(conn)?;
            Ok(())
        })
    }

    /// Returns pending refills that do not yet have a supply operation.
    pub(crate) fn queued_resupply(&self) -> Result<Vec<ResupplyDeposit>> {
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "SELECT resupply.liq_id, resupply.operation_id, resupply.proceeds_json FROM liquidation_resupply AS resupply \
             LEFT JOIN supply_operations AS operation USING (operation_id) WHERE resupply.active = 1 \
             AND operation.operation_id IS NULL ORDER BY resupply.rowid LIMIT 100",
        ).load::<ProceedsRow>(&mut conn)?.into_iter().map(|row| Ok(ResupplyDeposit {
            liquidation_id: row.liq_id,
            proceeds: serde_json::from_str(&row.proceeds_json)?,
        })).collect()
    }

    /// Creates the fixed supply operation once its pool is available.
    pub(crate) fn start_resupply(&self, deposit: ResupplyDeposit, lending: Principal, ic_url: &str) -> Result<()> {
        self.ensure_writable()?;
        let ledger = ledger_of(&deposit.proceeds.token).map_err(anyhow::Error::msg)?;
        self.get_conn()?.immediate_transaction(|conn| {
            if supply_pool_is_owned(conn, deposit.proceeds.pool)? {
                return Ok(());
            }
            if open_intents(conn, true)?.into_iter().any(|entry| {
                entry.request.funding == crate::liquidation::funding_policy::SelectedFunding::Wallet
                    && ledger_of(&entry.request.debt_asset).ok() == Some(ledger)
            }) {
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

    pub(crate) fn reserved_resupply_proceeds(
        &self,
        ledger: Principal,
        owner: Principal,
        except_operation: Option<&str>,
    ) -> Result<Nat> {
        let mut conn = self.get_conn()?;
        reserved_proceeds(&mut conn, ledger, owner, except_operation)
    }
}

pub(super) fn wallet_has_reserved_proceeds(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    #[derive(QueryableByName)]
    struct Active {
        #[diesel(sql_type = Integer)]
        active: i32,
    }
    Ok(
        diesel::sql_query("SELECT active FROM liquidation_resupply WHERE ledger = ? AND active = 1 LIMIT 1")
            .bind::<Text, _>(ledger.to_text())
            .get_result::<Active>(conn)
            .optional()?
            .is_some_and(|row| row.active == 1),
    )
}

pub(super) fn reserved_proceeds(
    conn: &mut SqliteConnection,
    ledger: Principal,
    owner: Principal,
    except_operation: Option<&str>,
) -> Result<Nat> {
    let rows = diesel::sql_query(
        "SELECT liq_id, operation_id, proceeds_json FROM liquidation_resupply WHERE ledger = ? AND active = 1",
    )
    .bind::<Text, _>(ledger.to_text())
    .load::<ProceedsRow>(conn)?;
    let mut reserved = Nat::from(0u8);
    for row in rows {
        if except_operation != Some(row.operation_id.as_str()) {
            let proceeds: DebtProceeds = serde_json::from_str(&row.proceeds_json)?;
            if proceeds.owner == owner {
                reserved += proceeds.received;
            }
        }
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
