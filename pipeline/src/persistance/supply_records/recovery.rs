//! Schedules pool checks on the signed requests independently of finalizer writes.
use super::*;
use crate::{
    persistance::{AcceptedWithdrawal, LiqResultRecord},
    wal::decode_receipt_wrapper,
};

pub(in crate::persistance) fn record_holding(
    conn: &mut SqliteConnection,
    prior: &LiqResultRecord,
    next: &LiqResultRecord,
) -> Result<()> {
    let holding = |row| {
        decode_receipt_wrapper(row)
            .ok()
            .flatten()
            .and_then(|meta| meta.share_holding)
    };
    let Some(after) = holding(next) else { return Ok(()) };
    let Some(id) = after.withdrawal_ingress else {
        return Ok(());
    };
    let before = holding(prior).ok_or_else(|| anyhow::anyhow!("missing prior holding"))?;
    if before.debit_pending() && !after.debit_pending() {
        anyhow::ensure!(before.withdrawal_ingress == Some(id), "changed signed withdrawal");
        if after.withdrawals == before.withdrawals {
            return record_absence(conn, id);
        }
        let Some((latest, earlier)) = after.withdrawals.split_last() else {
            anyhow::bail!("missing accepted withdrawal");
        };
        anyhow::ensure!(earlier == before.withdrawals, "changed earlier withdrawals");
        schedule(conn, id, latest)?;
    } else {
        anyhow::ensure!(
            after.withdrawals == before.withdrawals,
            "withdrawal has no pending request"
        );
    }
    Ok(())
}

/// Reserves a previous watcher's outflow ID without inventing a signed ingress.
pub(in crate::persistance) fn record_import(
    conn: &mut SqliteConnection,
    next: &LiqResultRecord,
    network: &WithdrawalNetwork,
) -> Result<()> {
    let holding = decode_receipt_wrapper(next)
        .map_err(anyhow::Error::msg)?
        .and_then(|meta| meta.share_holding)
        .ok_or_else(|| anyhow::anyhow!("missing imported holding"))?;
    let [slice] = holding.withdrawals.as_slice() else {
        anyhow::bail!("expected one imported outflow");
    };
    anyhow::ensure!(
        holding.previous_proceeds.is_some() && holding.withdrawal_ingress.is_none() && holding.open.is_none(),
        "invalid withdrawal import"
    );
    let id = format!("legacy/{}", next.id);
    record_attempt(
        conn,
        &id,
        SupplyPositionKey {
            profile: holding.profile,
            pool: holding.pool,
        },
        slice.destination,
        u64::try_from(slice.accepted_at)?,
        network,
    )?;
    schedule(conn, id, slice)
}

/// Excludes a rejected or confirmed absent request from future outflow matches.
pub(super) fn record_absence(conn: &mut SqliteConnection, id: ic_agent::RequestId) -> Result<()> {
    let changed = diesel::sql_query(
        "UPDATE withdrawal_attempts SET absent = 1 WHERE request_id = ? AND outflow_id IS NULL AND absent = 0",
    )
    .bind::<Text, _>(id.to_string())
    .execute(conn)?;
    anyhow::ensure!(changed == 1, "withdrawal is no longer pending");
    Ok(())
}

/// Saves a manual debit and schedules its check in the same transaction.
pub(super) fn record_manual(
    conn: &mut SqliteConnection,
    saved: &SupplyOperation,
    next: &SupplyOperation,
    withdrawal: &AcceptedWithdrawal,
) -> Result<()> {
    let SupplyPhase::Withdrawing { amount, .. } = saved.effective_phase() else {
        anyhow::bail!("missing pending withdrawal");
    };
    let id = saved
        .withdrawal_ingress
        .ok_or_else(|| anyhow::anyhow!("missing withdrawal ingress"))?;
    anyhow::ensure!(
        next.withdrawal_ingress == Some(id)
            && saved.request.action == SupplyAction::Withdraw
            && saved.owner == next.owner
            && saved.lending_canister == next.lending_canister
            && saved.ic_url == next.ic_url
            && saved.request.pool == withdrawal.pool
            && saved.owner == withdrawal.destination
            && saved.token.as_ref().and_then(|token| ledger_of(token).ok()) == Some(withdrawal.ledger)
            && withdrawal.amount > 0u8
            && withdrawal.amount <= *amount
            && !withdrawal.outflow_id.trim().is_empty(),
        "withdrawal differs from the signed request"
    );
    schedule(conn, id, withdrawal)
}

fn schedule(conn: &mut SqliteConnection, id: impl std::fmt::Display, slice: &AcceptedWithdrawal) -> Result<()> {
    let first = AcceptedWithdrawal::uses_subaccount(slice.ledger).then(|| slice.accepted_at.saturating_add(60));
    let changed = diesel::sql_query(
        "UPDATE withdrawal_attempts SET outflow_id = ?, accepted_at = ?, check_after = ?
        WHERE request_id = ? AND pool = ? AND destination = ? AND absent = 0
          AND (outflow_id IS NULL OR (outflow_id = ? AND accepted_at = ? AND check_after IS NULL))",
    )
    .bind::<Text, _>(&slice.outflow_id)
    .bind::<BigInt, _>(slice.accepted_at)
    .bind::<Nullable<BigInt>, _>(first)
    .bind::<Text, _>(id.to_string())
    .bind::<Text, _>(slice.pool.to_text())
    .bind::<Text, _>(slice.destination.to_text())
    .bind::<Text, _>(&slice.outflow_id)
    .bind::<BigInt, _>(slice.accepted_at)
    .execute(conn)?;
    anyhow::ensure!(changed == 1, "accepted withdrawal differs from the signed attempt");
    Ok(())
}

#[derive(QueryableByName)]
pub(crate) struct DueCheck {
    #[diesel(sql_type = Text)]
    pub request_id: String,
    #[diesel(sql_type = Text)]
    pub outflow_id: String,
    #[diesel(sql_type = Text)]
    pub pool: String,
    #[diesel(sql_type = Text)]
    pub destination: String,
    #[diesel(sql_type = BigInt)]
    pub accepted_at: i64,
    #[diesel(sql_type = BigInt)]
    pub check_after: i64,
}

pub(crate) enum CheckResult {
    Done,
    Retry(i64),
    Failed,
}

impl SqliteWalStore {
    pub(crate) fn due_checks(&self, network: &WithdrawalNetwork, now: i64) -> Result<Vec<DueCheck>> {
        Ok(diesel::sql_query(
            "SELECT request_id, outflow_id, pool, destination, accepted_at, check_after
            FROM withdrawal_attempts
            WHERE rtrim(ic_url, '/') = rtrim(?, '/') AND lending_canister = ? AND check_after <= ?
            ORDER BY check_after, request_id LIMIT 32",
        )
        .bind::<Text, _>(&network.ic_url)
        .bind::<Text, _>(network.lending_canister.to_text())
        .bind::<BigInt, _>(now)
        .load(&mut self.get_conn()?)?)
    }

    pub(crate) fn finish_check(&self, check: &DueCheck, result: &CheckResult) -> Result<bool> {
        self.ensure_writable()?;
        let next = match result {
            CheckResult::Retry(at) => Some(*at),
            _ => None,
        };
        Ok(diesel::sql_query(
            "UPDATE withdrawal_attempts SET check_after = ?, check_failed = ?
            WHERE request_id = ? AND check_after = ?",
        )
        .bind::<Nullable<BigInt>, _>(next)
        .bind::<Bool, _>(matches!(result, CheckResult::Failed))
        .bind::<Text, _>(&check.request_id)
        .bind::<BigInt, _>(check.check_after)
        .execute(&mut self.get_conn()?)?
            == 1)
    }
}
