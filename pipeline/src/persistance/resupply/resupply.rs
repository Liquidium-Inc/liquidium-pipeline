//! Groups outstanding debt proceeds by position and charges each confirmed refill once.
use anyhow::{Context, Result, ensure};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{BigInt, Integer, Nullable, Text},
};
use liquidium_pipeline_core::tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::liquidation::{
    share_position_adapter::ledger_of,
    supply_service::{SupplyAction, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet},
};

use super::{
    ResultStatus, now_secs,
    sqlite::SqliteWalStore,
    supply_records::{check_deposit, supply_pool_is_owned},
};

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
pub(crate) struct RefillPart {
    pub liquidation_id: String,
    pub amount: Nat,
    pub fee: Nat,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ResupplyDeposit {
    pub proceeds: DebtProceeds,
    pub parts: Vec<RefillPart>,
}

#[derive(Serialize, Deserialize)]
struct Refill {
    proceeds: DebtProceeds,
    #[serde(skip_serializing_if = "Option::is_none")]
    remaining: Option<Nat>,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Destination {
    owner: Principal,
    profile: Principal,
    pool: Principal,
    ledger: Principal,
    decimals: u8,
}

impl DebtProceeds {
    fn destination(&self) -> Result<Destination> {
        Ok(Destination {
            owner: self.owner,
            profile: self.profile,
            pool: self.pool,
            ledger: ledger_of(&self.token).map_err(anyhow::Error::msg)?,
            decimals: self.token.decimals(),
        })
    }
}

impl Refill {
    fn pending(json: &str) -> Result<(Destination, Self)> {
        let refill: Self = serde_json::from_str(json)?;
        Ok((refill.proceeds.destination()?, refill))
    }
}

impl ResupplyDeposit {
    /// Builds an unsaved request so a full or frozen pool never reserves a worker slot.
    pub(crate) fn into_operation(self, main: Principal, lending: Principal, network: &str) -> SupplyOperation {
        let request = SupplyRequest {
            id: uuid::Uuid::new_v4().to_string(),
            pool: self.proceeds.pool,
            action: SupplyAction::Deposit {
                source: SupplyWallet::Resupply,
            },
            amount: ChainTokenAmount::from_raw(self.proceeds.token.clone(), self.proceeds.received.clone()).formatted(),
        };
        let mut operation = SupplyOperation::new(request, main, lending, network.to_owned());
        operation.resupply = Some(self);
        operation
    }

    /// Takes the oldest proceeds first and splits both fees proportionally without rounding loss.
    fn allocate(&mut self, conn: &mut SqliteConnection, debit: Nat, fees: Nat) -> Result<()> {
        ensure!(debit > fees && debit <= self.proceeds.received, "invalid refill debit");
        let destination = self.proceeds.destination()?;
        let mut total = Nat::default();
        let mut charged = Nat::default();
        let mut used = 0;
        for part in &mut self.parts {
            let saved = saved_refill(conn, &part.liquidation_id)?.context("missing refill proceeds")?;
            ensure!(
                saved.proceeds.destination()? == destination && saved.remaining.as_ref() == Some(&part.amount),
                "refill proceeds changed during preparation"
            );
            part.amount = part.amount.clone().min(debit.clone() - total.clone());
            total += part.amount.clone();
            let cumulative_fee = total.clone() * fees.clone() / debit.clone();
            part.fee = cumulative_fee.clone() - charged;
            charged = cumulative_fee;
            used += 1;
            if total == debit {
                break;
            }
        }
        ensure!(total == debit && charged == fees, "incomplete refill allocation");
        self.parts.truncate(used);
        self.proceeds.received = debit;
        Ok(())
    }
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
    /// Saves the original proceeds once so repeated finalization cannot reset a partial refill.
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
            let refill = Refill {
                remaining: Some(proceeds.received.clone()),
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

    /// Groups only unspent proceeds and leaves active refills to their original recovery path.
    pub(crate) fn queued_resupply(&self) -> Result<Vec<ResupplyDeposit>> {
        #[derive(QueryableByName)]
        struct Queued {
            #[diesel(sql_type = Text)]
            liq_id: String,
            #[diesel(sql_type = Text)]
            resupply_json: String,
        }
        let mut conn = self.get_conn()?;
        let mut batches = BTreeMap::new();
        let rows = diesel::sql_query(
            "SELECT liq_id, resupply_json FROM liquidation_results
             WHERE json_valid(resupply_json) AND json_type(resupply_json, '$.remaining') IS NOT NULL ORDER BY rowid",
        )
        .load::<Queued>(&mut conn)?;
        for row in rows {
            let (destination, refill) = match Refill::pending(&row.resupply_json) {
                Ok(pair) => pair,
                Err(error) => {
                    tracing::warn!(liquidation_id = %row.liq_id, %error, "Skipping unreadable refill");
                    continue;
                }
            };
            let Some(amount) = refill.remaining else { continue };
            let batch = batches.entry(destination).or_insert_with(|| {
                let mut proceeds = refill.proceeds;
                proceeds.received = Nat::default();
                ResupplyDeposit {
                    proceeds,
                    parts: Vec::new(),
                }
            });
            batch.proceeds.received += amount.clone();
            batch.parts.push(RefillPart {
                liquidation_id: row.liq_id,
                amount,
                fee: Nat::default(),
            });
        }
        let mut ready = Vec::new();
        for batch in batches.into_values() {
            if !supply_pool_is_owned(&mut conn, batch.proceeds.pool)? {
                ready.push(batch);
            }
        }
        Ok(ready)
    }

    /// Rechecks the balance, pool and contributors before saving the exact first transfer.
    pub(crate) fn start_resupply(&self, mut operation: SupplyOperation) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            if supply_pool_is_owned(conn, operation.request.pool)? {
                return Ok(());
            }
            let SupplyPhase::Funding {
                profile,
                source_account,
                ..
            } = &operation.phase
            else {
                anyhow::bail!("refill has no prepared transfer");
            };
            ensure!(
                operation.valid_refill_source(source_account.owner) && source_account.subaccount.is_none(),
                "invalid refill source"
            );
            let token = operation.token.as_ref().context("missing refill token")?;
            let ledger = ledger_of(token).map_err(anyhow::Error::msg)?;
            let debit = check_deposit(conn, &operation)?;
            let batch = operation.resupply.as_mut().context("missing refill allocation")?;
            ensure!(
                batch.proceeds.profile == *profile
                    && batch.proceeds.destination()?.ledger == ledger
                    && batch.proceeds.token.decimals() == token.decimals(),
                "refill destination changed"
            );
            batch.allocate(conn, debit.clone(), token.fee() * 2u8)?;
            operation.request.amount = ChainTokenAmount::from_raw(token.clone(), debit).formatted();
            diesel::sql_query(
                "INSERT INTO supply_operations(operation_id, pool, active, state_json) VALUES (?, ?, 1, ?)",
            )
            .bind::<Text, _>(&operation.request.id)
            .bind::<Text, _>(operation.request.pool.to_text())
            .bind::<Text, _>(serde_json::to_string(&operation)?)
            .execute(conn)?;
            Ok(())
        })
    }
}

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

/// Reads just the profit field so an unrelated receipt error cannot stall the entire batch.
fn adjusted_profit(conn: &mut SqliteConnection, part: &RefillPart) -> Result<Option<String>> {
    #[derive(QueryableByName)]
    struct Profit {
        #[diesel(sql_type = Nullable<Text>)]
        realized: Option<String>,
    }
    let row = diesel::sql_query(
        "SELECT CASE WHEN json_valid(meta_json) THEN
          json_extract(meta_json, '$.profit_snapshot.realized_profit_raw') END AS realized
         FROM liquidation_results WHERE liq_id = ?",
    )
    .bind::<Text, _>(&part.liquidation_id)
    .get_result::<Profit>(conn)?;
    let Some(realized) = row.realized else { return Ok(None) };
    let Ok(previous) = realized.parse::<candid::Int>() else {
        tracing::warn!(liquidation_id = %part.liquidation_id, "Cannot adjust malformed profit, fee retained in refill");
        return Ok(None);
    };
    Ok(Some((previous.0 - candid::Int::from(part.fee.clone()).0).to_string()))
}

/// Retires only the credited batch and keeps each remainder eligible for the next worker tick.
pub(super) fn finish_resupply(conn: &mut SqliteConnection, deposit: &ResupplyDeposit) -> Result<()> {
    for part in &deposit.parts {
        let id = &part.liquidation_id;
        let mut refill = saved_refill(conn, id)?.context("missing refill proceeds")?;
        let remaining = refill.remaining.context("refill already consumed")?;
        ensure!(remaining >= part.amount, "refill exceeds remaining proceeds");
        refill.remaining = (remaining > part.amount).then(|| remaining - part.amount.clone());
        let profit = adjusted_profit(conn, part)?;
        let now = now_secs();
        diesel::sql_query(
            "UPDATE liquidation_results SET resupply_json = ?1,
              meta_json = CASE WHEN ?2 IS NULL THEN meta_json ELSE
                json_set(meta_json, '$.profit_snapshot.realized_profit_raw', ?2, '$.profit_snapshot.updated_at', ?3) END,
              updated_at = ?3 WHERE liq_id = ?4",
        )
        .bind::<Text, _>(serde_json::to_string(&refill)?)
        .bind::<Nullable<Text>, _>(profit)
        .bind::<BigInt, _>(now)
        .bind::<Text, _>(id)
        .execute(conn)?;
    }
    Ok(())
}

pub(super) fn initialize_schema(conn: &mut SqliteConnection) -> Result<()> {
    if !has_refill_column(conn)? {
        conn.batch_execute("ALTER TABLE liquidation_results ADD COLUMN resupply_json TEXT")?;
    }
    conn.batch_execute(
        "CREATE INDEX IF NOT EXISTS idx_refill_pending ON liquidation_results(liq_id)
         WHERE json_valid(resupply_json) AND json_type(resupply_json, '$.remaining') IS NOT NULL;",
    )?;
    Ok(())
}
