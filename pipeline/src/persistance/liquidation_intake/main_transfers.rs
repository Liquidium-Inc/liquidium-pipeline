//! Saves pending Main sends, approval fees and confirmed top-ups in the intent journal.
use super::{LiquidationIntentStatus as Status, OpenIntent, SqliteWalStore, open_intents};
use crate::accounting::wallet::{Debit, DebitId, MainJournal, Spend};
use crate::{
    liquidation::{
        funding_policy::{MainFunds, SelectedFunding},
        supply_service::{SupplyOperation, SupplyPhase},
    },
    persistance::{
        resupply::{reserved_proceeds, wallet_receipt_bound, swap_openings},
        supply_records::pending_deposits,
    },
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

pub(crate) use crate::accounting::wallet::{MainWalletHold, Obligations};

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
    MainSend,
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
                TransferJournal::MainSend => (
                    "SELECT request_json FROM liquidation_intents WHERE intent_id = ? AND status = ?",
                    "UPDATE liquidation_intents SET request_json = json_set(request_json, '$.transfer_ingress', json(?))
                     WHERE intent_id = ? AND status = ?",
                    Status::MainPending as i32,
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
    pub(crate) fn prepare_main_withdrawal(&self, withdrawal: &MainWithdrawal, funds: &MainFunds) -> Result<()> {
        self.ensure_writable()?;
        let required = withdrawal.debit()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let current = obligations(conn, withdrawal.owner, withdrawal.ledger)?;
            funds.check(withdrawal.owner, withdrawal.ledger, &current, Spend::Free, &required)?;
            diesel::sql_query(
                "INSERT INTO liquidation_intents (intent_id, status, request_json, scope_json, created_at, updated_at)
                 VALUES (?, ?, ?, ?, ?, 0)",
            )
            .bind::<Text, _>(&withdrawal.id)
            .bind::<Integer, _>(Status::MainPending as i32)
            .bind::<Text, _>(serde_json::to_string(withdrawal)?)
            .bind::<Text, _>(serde_json::to_string(&funds.debit_read())?)
            .bind::<BigInt, _>(withdrawal.created_at)
            .execute(conn)?;
            Ok(())
        })
    }

    pub(crate) fn prepared_main_withdrawal(&self, id: &str) -> Result<Option<MainWithdrawal>> {
        diesel::sql_query("SELECT request_json FROM liquidation_intents WHERE intent_id = ? AND status = ?")
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::MainPending as i32)
            .get_result::<SavedRequest>(&mut self.get_conn()?)
            .optional()?
            .map(|row| serde_json::from_str(&row.request_json).map_err(Into::into))
            .transpose()
    }

    /// Preserves the original request and records the outcome once.
    pub(crate) fn resolve_main_withdrawal(&self, id: &str, resolution: MainWithdrawalResolution) -> Result<()> {
        self.close_main_send(
            id,
            &serde_json::to_string(&resolution)?,
            matches!(resolution, MainWithdrawalResolution::Landed { .. }),
        )
    }

    fn close_main_send(&self, id: &str, receipt: &str, landed: bool) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            if landed {
                let row = diesel::sql_query(
                    "SELECT request_json FROM liquidation_intents WHERE intent_id = ? AND status = ?",
                )
                .bind::<Text, _>(id)
                .bind::<Integer, _>(Status::MainPending as i32)
                .get_result::<SavedRequest>(conn)?;
                let send: MainWithdrawal = serde_json::from_str(&row.request_json)?;
                spent(conn, send.ledger, DebitId::Intent(id.into()), &send.debit()?)?;
            }
            let changed = diesel::sql_query(
                "UPDATE liquidation_intents SET status = ?, receipt_json = ?, updated_at = ?
             WHERE intent_id = ? AND status = ?",
            )
            .bind::<Integer, _>(Status::MainResolved as i32)
            .bind::<Text, _>(receipt)
            .bind::<BigInt, _>(now_ts())
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::MainPending as i32)
            .execute(conn)?;
            ensure!(changed == 1, "Main withdrawal is no longer pending");
            Ok(())
        })
    }

    pub(crate) fn pending_main_withdrawals(&self) -> Result<Vec<MainWithdrawal>> {
        diesel::sql_query(
            "SELECT request_json FROM liquidation_intents WHERE status = ? ORDER BY updated_at, created_at",
        )
        .bind::<Integer, _>(Status::MainPending as i32)
        .load::<SavedRequest>(&mut self.get_conn()?)?
        .into_iter()
        .map(|row| Ok(serde_json::from_str(&row.request_json)?))
        .collect()
    }

    pub(crate) fn mark_main_withdrawal_checked(&self, id: &str) -> Result<()> {
        self.ensure_writable()?;
        diesel::sql_query("UPDATE liquidation_intents SET updated_at = ? WHERE intent_id = ? AND status = ?")
            .bind::<BigInt, _>(now_ts())
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::MainPending as i32)
            .execute(&mut self.get_conn()?)?;
        Ok(())
    }

    pub(crate) fn finish_main_attempt(&self, id: &str, landed: bool) -> Result<()> {
        self.close_main_send(id, r#""finished""#, landed)
    }

    #[cfg(test)]
    pub(crate) fn finish_main_withdrawal(&self, id: &str) -> Result<()> {
        self.finish_main_attempt(id, true)
    }
}

pub(super) fn main_withdrawal_pending(conn: &mut SqliteConnection, ledger: Principal) -> Result<bool> {
    Ok(diesel::sql_query(PENDING_SENDS)
        .bind::<Integer, _>(Status::MainPending as i32)
        .bind::<Text, _>(ledger.to_text())
        .get_result::<SavedRequest>(conn)
        .optional()?
        .is_some())
}

#[derive(QueryableByName)]
struct PendingSend {
    #[diesel(sql_type = Text)]
    request_json: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<Text>)]
    scope_json: Option<String>,
}

const PENDING_SENDS: &str = "SELECT request_json, scope_json FROM liquidation_intents
    WHERE status = ? AND json_extract(request_json, '$.ledger') = ?";

/// Counts settlements that can change Main during a read.
/// Excludes a supply-funded swap until it can deliver funds to Main.
fn settled(conn: &mut SqliteConnection, ledger: Principal) -> Result<i64> {
    #[derive(QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        total: i64,
    }
    Ok(diesel::sql_query("SELECT
        (SELECT COUNT(*) FROM liquidation_results WHERE resupply_json IS NOT NULL AND
            json_extract(resupply_json, '$.proceeds.token.Icp.ledger') = ?) +
        (SELECT COUNT(*) FROM liquidation_intents WHERE status IN (?,?) AND
            CASE WHEN json_valid(scope_json) THEN
                CASE WHEN json_type(scope_json,'$.supply_ingress') IS NULL
                     OR json_extract(scope_json,'$.proceeds') = 'Collateral'
                     THEN json_extract(scope_json,'$.ledger') END
            WHEN json_valid(request_json) THEN json_extract(request_json,'$.debt_asset.Icp.ledger') END = ?) +
        (SELECT COUNT(*) FROM liquidation_intents WHERE status = ? AND json_extract(request_json,'$.ledger') = ?) +
        (SELECT COUNT(*) FROM liquidation_intents WHERE status = ? AND json_extract(request_json,'$[0]') = ?) +
        (SELECT COUNT(*) FROM supply_operations WHERE CASE WHEN json_valid(state_json) THEN
            json_extract(state_json,'$.token.Icp.ledger') = ? AND json_extract(state_json,'$.request.action.Deposit.source') = 'Main'
            AND (active = 0 OR json_type(state_json,'$.phase.Crediting') = 'object'
                OR json_type(state_json,'$.phase.NeedsReview.previous.Crediting') = 'object') END) AS total")
        .bind::<Text, _>(ledger.to_text())
        .bind::<Integer, _>(Status::Accepted as i32)
        .bind::<Integer, _>(Status::Failed as i32)
        .bind::<Text, _>(ledger.to_text())
        .bind::<Integer, _>(Status::MainResolved as i32)
        .bind::<Text, _>(ledger.to_text())
        .bind::<Integer, _>(Status::MainTopUp as i32)
        .bind::<Text, _>(ledger.to_text())
        .bind::<Text, _>(ledger.to_text())
        .get_result::<Count>(conn)?.total)
}

fn send_debit(prepared: &PreparedSend, ledger: Principal) -> Result<Nat> {
    let send = IcpSend::from_prepared(prepared).map_err(anyhow::Error::msg)?;
    ensure!(send.ledger == ledger, MainWalletHold::Unverified(ledger));
    Ok(send.amount + send.fee.ok_or(MainWalletHold::Unverified(ledger))?)
}

pub(in crate::persistance) fn deposit_debit(op: &SupplyOperation, ledger: Principal) -> Result<Nat> {
    let phase = op.effective_phase();
    let SupplyPhase::Funding { prepared, .. } = phase else {
        return Err(MainWalletHold::Unverified(ledger).into());
    };
    send_debit(prepared, ledger)
}

impl MainWithdrawal {
    /// Derives the exact charge from the same prepared operation used for recovery.
    pub(super) fn debit(&self) -> Result<Nat> {
        match (&self.approval, &self.prepared) {
            (Some(approval), None) => Ok(approval.fee.clone()),
            (None, Some(prepared)) => send_debit(prepared, self.ledger),
            _ => Err(MainWalletHold::Unverified(self.ledger).into()),
        }
    }
}

pub(in crate::persistance) fn obligations(
    conn: &mut SqliteConnection,
    owner: Principal,
    ledger: Principal,
) -> Result<Obligations> {
    let open = open_intents(conn)?;
    obligations_with_open(conn, owner, ledger, open)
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
                before: entry.scope.debit_read,
            });
        }
    }
    for row in diesel::sql_query(PENDING_SENDS)
        .bind::<Integer, _>(Status::MainPending as i32)
        .bind::<Text, _>(ledger.to_text())
        .load::<PendingSend>(conn)?
    {
        let saved: MainWithdrawal = serde_json::from_str(&row.request_json)?;
        ensure!(saved.owner == owner, MainWalletHold::Unverified(ledger));
        let debit = saved.debit()?;
        debits.push(Debit {
            id: DebitId::Intent(saved.id),
            amount: debit,
            before: row.scope_json.as_deref().map(serde_json::from_str).transpose()?,
        });
    }
    for deposit in pending_deposits(conn, owner, ledger)? {
        let debit = deposit_debit(&deposit, ledger)?;
        debits.push(Debit {
            id: DebitId::Deposit(deposit.request.id),
            amount: debit,
            before: deposit.debit_read,
        });
    }
    debits.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    Ok(Obligations {
        debits,
        reserved: reserved_proceeds(conn, ledger, Some(owner))?,
        incoming: wallet_receipt_bound(conn, ledger)?,
        settled: settled(conn, ledger)?,
    })
}

impl MainJournal for SqliteWalStore {
    fn obligations(&self, owner: Principal, ledger: Principal) -> Result<Obligations> {
        self.main_obligations(owner, ledger)
    }
}

impl SqliteWalStore {
    pub(crate) fn main_obligations(&self, owner: Principal, ledger: Principal) -> Result<Obligations> {
        self.get_conn()?.transaction(|conn| obligations(conn, owner, ledger))
    }

    #[cfg(test)]
    pub(crate) fn record_topup(&self, ledger: Principal, block: u64, amount: &Nat) -> Result<()> {
        self.record_topup_at(ledger, block, amount, 0)
    }

    pub(crate) fn record_topup_at(&self, ledger: Principal, block: u64, amount: &Nat, timestamp: i64) -> Result<()> {
        self.ensure_writable()?;

        let now = now_ts();
        self.get_conn()?.immediate_transaction(|conn| {
            let inserted = diesel::sql_query(
                "INSERT INTO liquidation_intents (intent_id, status, request_json, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT(intent_id) DO NOTHING",
            )
            .bind::<Text, _>(format!("topup/{ledger}/{block}"))
            .bind::<Integer, _>(Status::MainTopUp as i32)
            .bind::<Text, _>(serde_json::to_string(&(ledger, block, amount))?)
            .bind::<BigInt, _>(now)
            .bind::<BigInt, _>(now)
            .execute(conn)?;
            if inserted == 1 {
                adjust_openings(conn, ledger, |window| window.top_up(timestamp, amount))?;
            }
            Ok::<_, anyhow::Error>(())
        })?;
        ensure!(
            self.verified_topup(ledger, block, amount)?,
            "conflicting Main top-up evidence"
        );
        Ok(())
    }

    pub(crate) fn verified_topup(&self, ledger: Principal, block: u64, amount: &Nat) -> Result<bool> {
        let saved =
            diesel::sql_query("SELECT request_json FROM liquidation_intents WHERE intent_id = ? AND status = ?")
                .bind::<Text, _>(format!("topup/{ledger}/{block}"))
                .bind::<Integer, _>(Status::MainTopUp as i32)
                .get_result::<SavedRequest>(&mut self.get_conn()?)
                .optional()?;
        Ok(saved.is_some_and(|row| {
            serde_json::from_str::<(Principal, u64, Nat)>(&row.request_json)
                .is_ok_and(|(l, b, a)| l == ledger && b == block && a == *amount)
        }))
    }
}

/// Applies settled debits to pending return observations in the same commit that releases the claim.
pub(in crate::persistance) fn spent(
    conn: &mut SqliteConnection,
    ledger: Principal,
    id: DebitId,
    debit: &Nat,
) -> Result<()> {
    adjust_openings(conn, ledger, |window| window.spent(&id, debit))
}

fn adjust_openings(
    conn: &mut SqliteConnection,
    ledger: Principal,
    change: impl Fn(&mut crate::accounting::Provisional),
) -> Result<()> {
    for (id, mut window) in swap_openings(conn, ledger)? {
        if window.started == 0 {
            continue;
        }
        change(&mut window);
        diesel::sql_query("UPDATE liquidation_intents SET scope_json = json_set(scope_json, '$.opening', json(?)) WHERE intent_id = ?")
            .bind::<Text,_>(serde_json::to_string(&window)?)
            .bind::<Text,_>(id)
            .execute(conn)?;
    }
    Ok(())
}

impl SqliteWalStore {
    pub(crate) fn needs_swap_opening(&self, id: &str) -> Result<bool> {
        Ok(diesel::sql_query(
            "SELECT request_json FROM liquidation_intents WHERE liquidation_id = ?
            AND json_type(scope_json, '$.supply_ingress') = 'object' AND json_extract(scope_json,'$.proceeds') = 'Swap'
            AND json_type(scope_json, '$.opening') IS NULL",
        )
        .bind::<Text, _>(id)
        .get_result::<SavedRequest>(&mut self.get_conn()?)
        .optional()?
        .is_some())
    }

    pub(crate) fn begin_swap(
        &self,
        id: &str,
        before: &crate::accounting::SwapCheckpoint,
        window: crate::accounting::Provisional,
    ) -> Result<()> {
        let ledger = before.ledger;
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            ensure!(
                before.journal == obligations(conn, before.owner, ledger)?,
                MainWalletHold::Unverified(ledger)
            );
            let changed = diesel::sql_query(
                "UPDATE liquidation_intents SET scope_json = json_set(scope_json, '$.opening', json(?))
                WHERE liquidation_id = ? AND status = ? AND json_extract(scope_json,'$.ledger') = ?
                AND json_type(scope_json, '$.opening') IS NULL",
            )
            .bind::<Text, _>(serde_json::to_string(&window)?)
            .bind::<Text, _>(id)
            .bind::<Integer, _>(Status::Accepted as i32)
            .bind::<Text, _>(ledger.to_text())
            .execute(conn)?;
            ensure!(changed == 1, MainWalletHold::Unverified(ledger));
            Ok(())
        })
    }
}
