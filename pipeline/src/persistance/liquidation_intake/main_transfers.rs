//! Saves wallet debits and approval fees in the intent journal.
use super::{LiquidationIntentStatus as Status, OpenIntent, SqliteWalStore, open_intents};
use crate::accounting::wallet::{Debit, DebitId, Wallet, WalletJournal};
use crate::{
    liquidation::{
        funding_policy::{WalletFunds, SelectedFunding},
        supply_service::{SupplyOperation, SupplyPhase},
    },
    persistance::supply_records::pending_deposits,
    utils::now_ts,
};
use liquidium_pipeline_connectors::outbound::IcpSend;

#[cfg(test)]
#[path = "tests/main_transfers.rs"]
pub(in crate::persistance) mod tests;

use anyhow::{Result, ensure};
use candid::{Nat, Principal};
use diesel::{
    prelude::*,
    sql_types::{BigInt, Integer, Text},
};
use liquidium_pipeline_core::outbound::PreparedSend;
use serde::{Deserialize, Serialize};

pub(crate) use crate::accounting::wallet::{WalletHold, Obligations};

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Approval {
    pub id: ic_agent::RequestId,
    pub expires_ns: u64,
    pub fee: Nat,
}

impl Approval {
    /// Allows the next balance read to account for a fee after the signed approval expires.
    pub(crate) fn expired(&self, now: i64) -> bool {
        let horizon = now
            .saturating_sub(crate::liquidation::supply_service::CLOCK_MARGIN_SECS)
            .max(0) as u64;
        self.expires_ns < horizon.saturating_mul(1_000_000_000)
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum SendSource {
    #[default]
    Main,
    Trader,
}

impl SendSource {
    pub(crate) fn wallet(self, owner: Principal) -> Wallet {
        match self {
            Self::Main => Wallet::Main(owner),
            Self::Trader => Wallet::Trader(owner),
        }
    }
}

/// Stores the exact withdrawal identity before the first ledger call.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct WalletWithdrawal {
    #[serde(default)]
    pub source: SendSource,
    pub id: String,
    pub owner: Principal,
    pub ledger: Principal,
    pub lending: Principal,
    pub network: String,
    pub created_at: i64,
    pub prepared: Option<PreparedSend>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub balance_before: Option<Nat>,
    #[serde(default)]
    pub approval: Option<Approval>,
    #[serde(default)]
    pub transfer_ingress: Option<ic_agent::RequestId>,
}

#[derive(Debug, Serialize)]
pub(crate) enum MainWithdrawalResolution {
    Landed { block: u64 },
    Absent { evidence: String },
}

#[derive(QueryableByName)]
struct SavedRequest {
    #[diesel(sql_type = Text)]
    request_json: String,
}

pub(crate) enum TransferJournal {
    Deposit,
    WalletSend,
}

impl SqliteWalStore {
    /// Saves the first ledger request ID on the operation before sending it.
    pub(crate) fn track_transfer(
        &self,
        id: &str,
        update: &ic_agent::agent::signed::SignedUpdate,
        journal: TransferJournal,
    ) -> Result<Option<ic_agent::RequestId>> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let (select, update_request, pending) = match journal {
                TransferJournal::Deposit => (
                    "SELECT state_json AS request_json FROM supply_operations WHERE operation_id = ? AND active = ?",
                    "UPDATE supply_operations SET state_json = json_set(state_json, '$.transfer_ingress', json(?))
                     WHERE operation_id = ? AND active = ?",
                    1,
                ),
                TransferJournal::WalletSend => (
                    "SELECT request_json FROM liquidation_intents WHERE intent_id = ? AND status = ?",
                    "UPDATE liquidation_intents SET request_json = json_set(request_json, '$.transfer_ingress', json(?))
                     WHERE intent_id = ? AND status = ?",
                    Status::WalletPending as i32,
                ),
            };
            #[derive(Deserialize)]
            struct Ingress {
                transfer_ingress: Option<ic_agent::RequestId>,
            }
            let row = diesel::sql_query(select)
                .bind::<Text, _>(id)
                .bind::<Integer, _>(pending)
                .get_result::<SavedRequest>(conn)?;
            let previous = serde_json::from_str::<Ingress>(&row.request_json)?.transfer_ingress;
            if previous.is_none() {
                diesel::sql_query(update_request)
                    .bind::<Text, _>(serde_json::to_string(&update.request_id)?)
                    .bind::<Text, _>(id)
                    .bind::<Integer, _>(pending)
                    .execute(conn)?;
            }
            Ok(previous)
        })
    }

    /// Reserves only the prepared debit and its fee before the first send.
    pub(crate) fn prepare_wallet_withdrawal(&self, withdrawal: &WalletWithdrawal, funds: &WalletFunds) -> Result<()> {
        self.ensure_writable()?;
        let required = withdrawal.debit()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let wallet = withdrawal.source.wallet(withdrawal.owner);
            if withdrawal.source == SendSource::Trader {
                crate::persistance::sqlite::trader::ensure_idle(conn)?;
            }
            let current = obligations(conn, wallet, withdrawal.ledger)?;
            funds.check(wallet, withdrawal.ledger, &current, &required)?;
            diesel::sql_query(
                "INSERT INTO liquidation_intents (intent_id, status, request_json, created_at, updated_at)
                 VALUES (?, ?, ?, ?, 0)",
            )
            .bind::<Text, _>(&withdrawal.id)
            .bind::<Integer, _>(Status::WalletPending as i32)
            .bind::<Text, _>(serde_json::to_string(withdrawal)?)
            .bind::<BigInt, _>(withdrawal.created_at)
            .execute(conn)?;
            Ok(())
        })
    }

    pub(crate) fn prepared_wallet_withdrawal(&self, id: &str) -> Result<Option<WalletWithdrawal>> {
        diesel::sql_query("SELECT request_json FROM liquidation_intents WHERE intent_id = ? AND status = ?")
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::WalletPending as i32)
            .get_result::<SavedRequest>(&mut self.get_conn()?)
            .optional()?
            .map(|row| {
                let saved: WalletWithdrawal = serde_json::from_str(&row.request_json)?;
                ensure!(saved.id == id, "saved wallet withdrawal ID differs from the journal");
                saved.debit()?;
                Ok(saved)
            })
            .transpose()
    }

    /// Preserves the original request and records the outcome once.
    pub(crate) fn resolve_wallet_withdrawal(&self, id: &str, resolution: MainWithdrawalResolution) -> Result<()> {
        self.close_wallet_send(id, &serde_json::to_string(&resolution)?)
    }

    fn close_wallet_send(&self, id: &str, receipt: &str) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let changed = diesel::sql_query(
                "UPDATE liquidation_intents SET status = ?, receipt_json = ?, updated_at = ?
             WHERE intent_id = ? AND status = ?",
            )
            .bind::<Integer, _>(Status::WalletResolved as i32)
            .bind::<Text, _>(receipt)
            .bind::<BigInt, _>(now_ts())
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::WalletPending as i32)
            .execute(conn)?;
            ensure!(changed == 1, "wallet withdrawal is no longer pending");
            Ok(())
        })
    }

    pub(crate) fn pending_wallet_withdrawals(&self) -> Result<Vec<WalletWithdrawal>> {
        #[derive(QueryableByName)]
        struct PendingRow {
            #[diesel(sql_type = Text)]
            intent_id: String,
            #[diesel(sql_type = Text)]
            request_json: String,
        }

        let rows = diesel::sql_query(
            "SELECT intent_id, request_json FROM liquidation_intents WHERE status = ? ORDER BY updated_at, created_at",
        )
        .bind::<Integer, _>(Status::WalletPending as i32)
        .load::<PendingRow>(&mut self.get_conn()?)?;
        Ok(rows.into_iter().filter_map(|row| match serde_json::from_str::<WalletWithdrawal>(&row.request_json) {
            Ok(saved) if saved.id == row.intent_id && saved.debit().is_ok() => Some(saved),
            _ => {
                tracing::error!(intent_id = %row.intent_id, "Cannot read pending wallet withdrawal, keeping its claim");
                None
            }
        }).collect())
    }

    pub(crate) fn mark_wallet_withdrawal_checked(&self, id: &str) -> Result<()> {
        self.ensure_writable()?;
        diesel::sql_query("UPDATE liquidation_intents SET updated_at = ? WHERE intent_id = ? AND status = ?")
            .bind::<BigInt, _>(now_ts())
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::WalletPending as i32)
            .execute(&mut self.get_conn()?)?;
        Ok(())
    }

    pub(crate) fn finish_wallet_withdrawal(&self, id: &str) -> Result<()> {
        self.close_wallet_send(id, r#""finished""#)
    }
}

pub(super) fn main_withdrawal_pending(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(!pending_sends(conn, SendSource::Main, ledger)?.is_empty())
}

/// Reads the source even if the saved ledger cannot be decoded.
#[derive(Deserialize)]
pub(in crate::persistance) struct SendScope {
    #[serde(default)]
    pub source: SendSource,
    #[serde(default)]
    ledger: serde_json::Value,
}

/// Keeps malformed debits in scope unless the source or ledger rules them out.
fn pending_sends(conn: &mut SqliteConnection, source: SendSource, ledger: Principal) -> Result<Vec<SavedRequest>> {
    let rows = diesel::sql_query("SELECT request_json FROM liquidation_intents WHERE status = ?")
        .bind::<Integer, _>(Status::WalletPending as i32)
        .load::<SavedRequest>(conn)?;
    Ok(rows
        .into_iter()
        .filter(|row| match serde_json::from_str::<SendScope>(&row.request_json) {
            Ok(scope) => {
                scope.source == source
                    && serde_json::from_value::<Principal>(scope.ledger).map_or(true, |id| id == ledger)
            }
            Err(_) => true,
        })
        .collect())
}

/// Counts completed debits that could disappear from the journal during a balance read.
fn settled(conn: &mut SqliteConnection, wallet: Wallet, ledger: Principal) -> Result<i64> {
    #[derive(QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        total: i64,
    }
    use crate::persistance::supply_records::{DEPOSIT_LEDGER, DEPOSIT_SOURCE, SETTLED_DEPOSIT};
    let deposits = diesel::sql_query(format!(
        "SELECT COUNT(*) AS total FROM supply_operations
         WHERE {SETTLED_DEPOSIT} AND {DEPOSIT_LEDGER} = ? AND {DEPOSIT_SOURCE} = ?"
    ))
    .bind::<Text, _>(ledger.to_text())
        .bind::<Text, _>(wallet.deposit_source())
        .get_result::<Count>(conn)?.total;
    if matches!(wallet, Wallet::Resupply(_)) {
        return Ok(deposits);
    }
    let sends = diesel::sql_query(
        "SELECT COUNT(*) AS total FROM liquidation_intents WHERE status = ?
        AND CASE WHEN json_valid(request_json) THEN json_extract(request_json,'$.ledger') = ?
            AND coalesce(json_extract(request_json,'$.source'), 'Main') = ? END",
    )
    .bind::<Integer, _>(Status::WalletResolved as i32)
    .bind::<Text, _>(ledger.to_text())
    .bind::<Text, _>(wallet.deposit_source())
    .get_result::<Count>(conn)?
    .total;
    if matches!(wallet, Wallet::Trader(_)) {
        return Ok(deposits + sends);
    }
    let main = diesel::sql_query("SELECT
        (SELECT COUNT(*) FROM liquidation_intents WHERE status IN (?,?) AND
            CASE WHEN json_valid(scope_json) THEN
                CASE WHEN json_type(scope_json,'$.supply_ingress') IS NULL
                     THEN json_extract(scope_json,'$.ledger') END
            WHEN json_valid(request_json) THEN json_extract(request_json,'$.debt_asset.Icp.ledger') END = ?) AS total")
        .bind::<Integer, _>(Status::Accepted as i32)
        .bind::<Integer, _>(Status::Failed as i32)
        .bind::<Text, _>(ledger.to_text())
        .get_result::<Count>(conn)?.total;
    Ok(main + deposits + sends)
}

fn send_debit(prepared: &PreparedSend, ledger: Principal) -> Result<Nat> {
    let send = IcpSend::from_prepared(prepared).map_err(anyhow::Error::msg)?;
    ensure!(send.ledger == ledger, WalletHold::Unverified(ledger));
    Ok(send.amount + send.fee.ok_or(WalletHold::Unverified(ledger))?)
}

pub(in crate::persistance) fn deposit_debit(op: &SupplyOperation, ledger: Principal) -> Result<Nat> {
    let phase = op.effective_phase();
    let SupplyPhase::Funding { prepared, .. } = phase else {
        return Err(WalletHold::Unverified(ledger).into());
    };
    send_debit(prepared, ledger)
}

impl WalletWithdrawal {
    /// Derives the exact charge from the same prepared operation used for recovery.
    pub(super) fn debit(&self) -> Result<Nat> {
        match (&self.approval, &self.prepared) {
            (Some(approval), None) if self.source == SendSource::Main => Ok(approval.fee.clone()),
            (None, Some(prepared)) => send_debit(prepared, self.ledger),
            _ => Err(WalletHold::Unverified(self.ledger).into()),
        }
    }
}

pub(in crate::persistance) fn obligations(
    conn: &mut SqliteConnection,
    wallet: Wallet,
    ledger: Principal,
) -> Result<Obligations> {
    match wallet {
        Wallet::Main(owner) => {
            let open = open_intents(conn)?;
            obligations_with_open(conn, owner, ledger, open)
        }
        Wallet::Trader(owner) => {
            let (mut debits, settled) = crate::persistance::sqlite::trader::claims(conn, ledger)?;
            add_sends(conn, SendSource::Trader, owner, ledger, &mut debits)?;
            let mut snapshot = with_deposits(conn, wallet, ledger, debits)?;
            snapshot.settled += settled;
            Ok(snapshot)
        }
        Wallet::Resupply(_) => with_deposits(conn, wallet, ledger, Vec::new()),
    }
}

pub(super) fn obligations_with_open(
    conn: &mut SqliteConnection,
    owner: Principal,
    ledger: Principal,
    open: Vec<OpenIntent>,
) -> Result<Obligations> {
    let mut debits = Vec::new();
    for entry in open {
        if entry.scope.funding == SelectedFunding::Wallet && entry.scope.ledger == Some(ledger) {
            debits.push(Debit {
                id: DebitId::Intent(entry.id),
                amount: entry.scope.debit,
            });
        }
    }
    add_sends(conn, SendSource::Main, owner, ledger, &mut debits)?;
    with_deposits(conn, Wallet::Main(owner), ledger, debits)
}

fn add_sends(
    conn: &mut SqliteConnection,
    source: SendSource,
    owner: Principal,
    ledger: Principal,
    debits: &mut Vec<Debit>,
) -> Result<()> {
    for row in pending_sends(conn, source, ledger)? {
        let saved: WalletWithdrawal = serde_json::from_str(&row.request_json)?;
        ensure!(saved.owner == owner, WalletHold::Unverified(ledger));
        debits.push(Debit {
            amount: saved.debit()?,
            id: DebitId::Intent(saved.id),
        });
    }
    Ok(())
}

fn with_deposits(
    conn: &mut SqliteConnection,
    wallet: Wallet,
    ledger: Principal,
    mut debits: Vec<Debit>,
) -> Result<Obligations> {
    for deposit in pending_deposits(conn, wallet, ledger)? {
        debits.push(Debit {
            amount: deposit_debit(&deposit, ledger)?,
            id: DebitId::Deposit(deposit.request.id),
        });
    }
    debits.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Ok(Obligations {
        debits,
        settled: settled(conn, wallet, ledger)?,
    })
}

impl WalletJournal for SqliteWalStore {
    fn obligations(&self, wallet: Wallet, ledger: Principal) -> Result<Obligations> {
        self.get_conn()?.transaction(|conn| obligations(conn, wallet, ledger))
    }
}

impl SqliteWalStore {
    pub(crate) fn main_obligations(&self, owner: Principal, ledger: Principal) -> Result<Obligations> {
        self.obligations(Wallet::Main(owner), ledger)
    }
}
