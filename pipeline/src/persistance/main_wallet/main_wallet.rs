#[path = "capacity.rs"]
pub(crate) mod capacity;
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
};

pub(crate) const PREPARATION_TIMEOUT_SECS: i64 = 120;

#[derive(Debug, thiserror::Error)]
pub(crate) enum MainWalletHold {
    #[error("Main balance changed or has not been verified on ledger {0}")]
    Unverified(Principal),
    #[error("Main has a pending withdrawal on ledger {0}")]
    Withdrawal(Principal),
    #[error("Main may receive unsettled supply proceeds on ledger {0}")]
    UnsettledProceeds(Principal),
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
    /// Keeps the first request ID for status recovery and records replay attempts.
    pub(crate) fn track_transfer(
        &self,
        id: &str,
        update: &ic_agent::agent::signed::SignedUpdate,
    ) -> Result<Option<ic_agent::RequestId>> {
        #[derive(QueryableByName)]
        struct Existing {
            #[diesel(sql_type = Text)]
            request_id: String,
        }
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let previous = diesel::sql_query(
                "SELECT request_id FROM transfer_ingress WHERE operation_id = ? ORDER BY rowid LIMIT 1",
            )
            .bind::<Text, _>(id)
            .get_result::<Existing>(conn)
            .optional()?;
            diesel::sql_query(
                "INSERT OR IGNORE INTO transfer_ingress(operation_id, request_id, expiry) VALUES (?, ?, ?)",
            )
            .bind::<Text, _>(id)
            .bind::<Text, _>(update.request_id.to_string())
            .bind::<Text, _>(update.ingress_expiry.to_string())
            .execute(conn)?;
            Ok(previous
                .map(|row| row.request_id.parse::<ic_agent::RequestId>())
                .transpose()?)
        })
    }

    /// Records a preparation that cannot send funds until its fixed claim is saved.
    pub(crate) fn begin_main_withdrawal(&self, withdrawal: &MainWithdrawal) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let ledger = withdrawal.ledger;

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
            let reserved = reserved_proceeds(conn, withdrawal.ledger, withdrawal.owner, None)?;
            let available = crate::utils::nat_saturating_sub(balance, &reserved);
            if required > &available {
                return Err(MainWalletHold::Insufficient {
                    ledger: withdrawal.ledger, available, required: required.clone(),
                }.into());
            }
            capacity::reserve(conn, withdrawal.ledger, &withdrawal.id, required, None)?;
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
            let outcome = match &resolution {
                MainWithdrawalResolution::Landed { .. } => capacity::Outcome::Debited,
                MainWithdrawalResolution::Absent { .. } => capacity::Outcome::Refused,
            };
            capacity::settle(conn, &withdrawal.id, outcome)?;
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
        self.finish_send(id, capacity::Outcome::Refused)
    }

    pub(crate) fn finish_send(&self, id: &str, outcome: capacity::Outcome) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            diesel::sql_query("DELETE FROM main_wallet_withdrawals WHERE id = ?")
                .bind::<Text, _>(id)
                .execute(conn)?;
            capacity::settle(conn, id, outcome)
        })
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
        "CREATE TABLE IF NOT EXISTS transfer_ingress (
            operation_id TEXT NOT NULL, request_id TEXT NOT NULL, expiry TEXT NOT NULL,
            PRIMARY KEY(operation_id, request_id)
        );
        CREATE TABLE IF NOT EXISTS main_capacity (
            ledger TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL, network TEXT NOT NULL,
            revision BIGINT NOT NULL DEFAULT 0, available TEXT NOT NULL DEFAULT '0',
            observed TEXT NOT NULL DEFAULT '0', cutoff TEXT, pending INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS main_claims (
            id TEXT PRIMARY KEY NOT NULL, ledger TEXT NOT NULL, amount TEXT NOT NULL, ingress TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_main_claims_ledger ON main_claims(ledger);
        CREATE TABLE IF NOT EXISTS main_topups (
            ledger TEXT NOT NULL, block TEXT NOT NULL, amount TEXT NOT NULL, PRIMARY KEY(ledger, block)
        );
        CREATE TABLE IF NOT EXISTS main_wallet_withdrawals (\
        id TEXT PRIMARY KEY NOT NULL, ledger TEXT NOT NULL, created_at BIGINT NOT NULL, \
        checked_at BIGINT NOT NULL DEFAULT 0, \
        prepared INTEGER NOT NULL CHECK (prepared IN (0, 1)), state_json TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS main_wallet_withdrawal_resolutions (
            id TEXT PRIMARY KEY NOT NULL, state_json TEXT NOT NULL,
            resolution_json TEXT NOT NULL, resolved_at BIGINT NOT NULL
        );",
    )?;
    #[derive(QueryableByName)]
    struct Legacy {
        #[diesel(sql_type = Text)]
        name: String,
    }
    if let Some(index) =
        diesel::sql_query("SELECT name FROM pragma_index_list('main_wallet_withdrawals') WHERE origin = 'u'")
            .get_result::<Legacy>(conn)
            .optional()?
    {
        tracing::debug!(index = index.name, "Migrating ledger-wide Main reservations");
        conn.immediate_transaction(|conn| -> Result<()> {
            conn.batch_execute("ALTER TABLE main_wallet_withdrawals RENAME TO old_main_sends;
                CREATE TABLE main_wallet_withdrawals (
                    id TEXT PRIMARY KEY NOT NULL, ledger TEXT NOT NULL, created_at BIGINT NOT NULL,
                    checked_at BIGINT NOT NULL DEFAULT 0, prepared INTEGER NOT NULL CHECK (prepared IN (0,1)), state_json TEXT NOT NULL);
                INSERT INTO main_wallet_withdrawals SELECT * FROM old_main_sends;
                DROP TABLE old_main_sends;")?;
            Ok(())
        })?;
    }
    Ok(())
}
