use anyhow::{Result, ensure};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{BigInt, Text},
};
use liquidium_pipeline_core::outbound::PreparedSend;
use serde::{Deserialize, Serialize};

use crate::utils::now_ts;

use super::{
    liquidation_intake::wallet_payment_pending,
    resupply::{reserved_proceeds, wallet_receipt_pending},
    sqlite::SqliteWalStore,
    supply_records::main_deposit_in_funding,
};

pub(crate) const PREPARATION_TIMEOUT_SECS: i64 = 120;

#[derive(Debug, thiserror::Error)]
pub(crate) enum MainWalletHold {
    #[error("Main has a pending withdrawal on ledger {0}")]
    Withdrawal(Principal),
    #[error("Main may receive unsettled supply proceeds on ledger {0}")]
    UnsettledProceeds(Principal),
    #[error("Main has another payment pending on ledger {0}")]
    Payment(Principal),
    #[error(
        "Main has {available} native units available on ledger {ledger} after resupply reservations, but the withdrawal and fee require {required}"
    )]
    Insufficient {
        ledger: Principal,
        available: Nat,
        required: Nat,
    },
}

/// Stores the exact withdrawal identity before the first ledger call.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct MainWithdrawal {
    pub id: String,
    pub owner: Principal,
    pub ledger: Principal,
    pub lending: Principal,
    pub network: String,
    pub created_at: i64,
    pub prepared: Option<PreparedSend>,
}

#[derive(Debug, Serialize)]
pub(crate) enum MainWithdrawalResolution {
    Landed { block: u64 },
    Absent { evidence: String },
}

#[derive(QueryableByName)]
struct SavedWithdrawal {
    #[diesel(sql_type = Text)]
    state_json: String,
}

impl SqliteWalStore {
    /// Blocks other Main payments before reading the withdrawal balance.
    pub(crate) fn begin_main_withdrawal(&self, withdrawal: &MainWithdrawal) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let ledger = withdrawal.ledger;
            ensure!(!main_withdrawal_pending(conn, ledger)?, MainWalletHold::Withdrawal(ledger));
            ensure!(!wallet_receipt_pending(conn, ledger)?, MainWalletHold::UnsettledProceeds(ledger));
            if wallet_payment_pending(conn, ledger)? || main_deposit_in_funding(conn, withdrawal.owner, ledger)? {
                return Err(MainWalletHold::Payment(ledger).into());
            }
            diesel::sql_query("INSERT INTO main_wallet_withdrawals (id, ledger, created_at, prepared, state_json) VALUES (?, ?, ?, 0, ?)")
                .bind::<Text, _>(&withdrawal.id)
                .bind::<Text, _>(ledger.to_text())
                .bind::<BigInt, _>(withdrawal.created_at)
                .bind::<Text, _>(serde_json::to_string(withdrawal)?)
                .execute(conn)?;
            Ok(())
        })
    }

    /// Saves the send only when the observed balance covers the amount, fee and reserved proceeds.
    pub(crate) fn prepare_main_withdrawal(
        &self,
        withdrawal: &MainWithdrawal,
        balance: &Nat,
        required: &Nat,
    ) -> Result<()> {
        self.ensure_writable()?;
        ensure!(
            withdrawal.prepared.is_some(),
            "Main withdrawal has no prepared transfer"
        );
        self.get_conn()?.immediate_transaction(|conn| {
            ensure!(
                !wallet_receipt_pending(conn, withdrawal.ledger)?,
                MainWalletHold::UnsettledProceeds(withdrawal.ledger)
            );
            let reserved = reserved_proceeds(conn, withdrawal.ledger, withdrawal.owner, None)?;
            let available = crate::utils::nat_saturating_sub(balance, &reserved);
            if required > &available {
                return Err(MainWalletHold::Insufficient {
                    ledger: withdrawal.ledger, available, required: required.clone(),
                }.into());
            }
            let changed = diesel::sql_query("UPDATE main_wallet_withdrawals SET prepared = 1, created_at = ?, state_json = ? WHERE id = ? AND prepared = 0")
                .bind::<BigInt, _>(withdrawal.created_at)
                .bind::<Text, _>(serde_json::to_string(withdrawal)?)
                .bind::<Text, _>(&withdrawal.id)
                .execute(conn)?;
            ensure!(changed == 1, "Main withdrawal preparation expired");
            Ok(())
        })
    }

    pub(crate) fn prepared_main_withdrawal(&self, id: &str) -> Result<Option<MainWithdrawal>> {
        diesel::sql_query("SELECT state_json FROM main_wallet_withdrawals WHERE id = ? AND prepared = 1")
            .bind::<Text, _>(id)
            .get_result::<SavedWithdrawal>(&mut self.get_conn()?)
            .optional()?
            .map(|row| serde_json::from_str(&row.state_json).map_err(Into::into))
            .transpose()
    }

    /// Records the reconciled outcome in the same transaction that releases Main.
    pub(crate) fn resolve_main_withdrawal(
        &self,
        withdrawal: &MainWithdrawal,
        resolution: MainWithdrawalResolution,
    ) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let removed = diesel::sql_query("DELETE FROM main_wallet_withdrawals WHERE id = ? AND prepared = 1")
                .bind::<Text, _>(&withdrawal.id)
                .execute(conn)?;
            ensure!(removed == 1, "Main withdrawal is no longer pending");
            diesel::sql_query(
                "INSERT INTO main_wallet_withdrawal_resolutions (id, state_json, resolution_json, resolved_at)
                 VALUES (?, ?, ?, ?)",
            )
            .bind::<Text, _>(&withdrawal.id)
            .bind::<Text, _>(serde_json::to_string(withdrawal)?)
            .bind::<Text, _>(serde_json::to_string(&resolution)?)
            .bind::<BigInt, _>(now_ts())
            .execute(conn)?;
            Ok(())
        })
    }

    pub(crate) fn pending_main_withdrawals(&self) -> Result<Vec<MainWithdrawal>> {
        diesel::sql_query(
            "SELECT state_json FROM main_wallet_withdrawals WHERE prepared = 1 ORDER BY checked_at, created_at",
        )
        .load::<SavedWithdrawal>(&mut self.get_conn()?)?
        .into_iter()
        .map(|row| Ok(serde_json::from_str(&row.state_json)?))
        .collect()
    }

    pub(crate) fn mark_main_withdrawal_checked(&self, id: &str) -> Result<()> {
        self.ensure_writable()?;
        diesel::sql_query("UPDATE main_wallet_withdrawals SET checked_at = ? WHERE id = ?")
            .bind::<BigInt, _>(now_ts())
            .bind::<Text, _>(id)
            .execute(&mut self.get_conn()?)?;
        Ok(())
    }

    /// Cleans up a request that could never have been sent because preparation did not finish.
    pub(crate) fn expire_unprepared_main_withdrawals(&self) -> Result<()> {
        self.ensure_writable()?;
        diesel::sql_query("DELETE FROM main_wallet_withdrawals WHERE prepared = 0 AND created_at <= ?")
            .bind::<BigInt, _>(now_ts() - PREPARATION_TIMEOUT_SECS)
            .execute(&mut self.get_conn()?)?;
        Ok(())
    }

    /// Releases the wallet guard after a terminal result or before any send was prepared.
    pub(crate) fn finish_main_withdrawal(&self, id: &str) -> Result<()> {
        self.ensure_writable()?;
        diesel::sql_query("DELETE FROM main_wallet_withdrawals WHERE id = ?")
            .bind::<Text, _>(id)
            .execute(&mut self.get_conn()?)?;
        Ok(())
    }
}

pub(super) fn main_withdrawal_pending(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(
        diesel::sql_query("SELECT state_json FROM main_wallet_withdrawals WHERE ledger = ? LIMIT 1")
            .bind::<Text, _>(ledger.to_text())
            .get_result::<SavedWithdrawal>(conn)
            .optional()?
            .is_some(),
    )
}

pub(super) fn initialize_schema(conn: &mut SqliteConnection) -> Result<()> {
    conn.batch_execute(
        "CREATE TABLE IF NOT EXISTS main_wallet_withdrawals (\
        id TEXT PRIMARY KEY NOT NULL, ledger TEXT NOT NULL UNIQUE, created_at BIGINT NOT NULL, \
        checked_at BIGINT NOT NULL DEFAULT 0, \
        prepared INTEGER NOT NULL CHECK (prepared IN (0, 1)), state_json TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS main_wallet_withdrawal_resolutions (
            id TEXT PRIMARY KEY NOT NULL, state_json TEXT NOT NULL,
            resolution_json TEXT NOT NULL, resolved_at BIGINT NOT NULL
        );",
    )?;
    Ok(())
}
