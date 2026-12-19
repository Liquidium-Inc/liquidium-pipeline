//! Matches overlapping withdrawals against their saved amounts and signed windows.
use super::*;
use crate::{
    liquidation::{
        share_position_adapter::WithdrawAccepted,
        supply_service::{CLOCK_MARGIN_SECS, WITHDRAW_LOOKBACK_SECS, WithdrawalAttempt},
    },
    persistance::OpenWithdraw,
};
use ic_agent::RequestId;
use std::collections::HashMap;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PendingWithdrawal {
    pub id: RequestId,
    pub expiry: u64,
    pub amount: Nat,
}

impl PendingWithdrawal {
    pub(crate) fn start(&self) -> u64 {
        self.expiry.saturating_sub(WITHDRAW_LOOKBACK_SECS as u64)
    }

    pub(crate) fn end(&self) -> u64 {
        self.expiry.saturating_add(CLOCK_MARGIN_SECS as u64)
    }

    pub(crate) fn covers(&self, outflow: &WithdrawAccepted) -> bool {
        outflow
            .accepted_at
            .and_then(|at| u64::try_from(at).ok())
            .is_some_and(|at| (self.start()..=self.end()).contains(&at))
    }
}

/// Reads the signed amounts from the existing journals only when multiple attempts overlap.
fn amounts(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<HashMap<RequestId, (u64, Nat)>> {
    let mut amounts = HashMap::new();
    let mut insert = |id, expiry, amount: Nat| -> Result<()> {
        anyhow::ensure!(
            amount != 0u8 && amounts.insert(id, (expiry, amount)).is_none(),
            "invalid withdrawal journal"
        );
        Ok(())
    };
    let manual = diesel::sql_query("SELECT state_json FROM supply_operations WHERE active = 1 AND pool = ?")
        .bind::<Text, _>(key.pool.to_text())
        .load::<JsonRow>(conn)?;
    for row in manual {
        let Ok(op) = row.operation() else { continue };
        if let Some(id) = op.withdrawal_ingress
            && let SupplyPhase::Withdrawing {
                profile,
                amount,
                expiry,
                ..
            } = op.effective_phase()
            && *profile == key.profile
        {
            insert(id, *expiry, amount.clone())?;
        }
    }
    let holdings = diesel::sql_query(format!(
        "SELECT meta_json AS state_json FROM liquidation_results WHERE ({ACTIVE_HOLDING_POOL}) = ?
         AND status IN (?, ?)"
    ))
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Integer, _>(ResultStatus::HeldAsShares as i32)
    .bind::<Integer, _>(ResultStatus::OperatorRequired as i32)
    .load::<JsonRow>(conn)?;
    for row in holdings {
        if let Ok(meta) = liquidation_metadata(&row.state_json)
            && let Some(holding) = meta.share_holding
            && holding.profile == key.profile
            && let Some(id) = holding.withdrawal_ingress
            && let Some(OpenWithdraw::Submitting {
                amount,
                expiry_timestamp: Some(expiry),
                ..
            }) = holding.open
        {
            insert(id, expiry, amount)?;
        }
    }
    Ok(amounts)
}

/// Groups only intersecting signed windows on the same network, position and destination.
fn overlapping(conn: &mut SqliteConnection, request: &WithdrawalAttempt<'_>) -> Result<Vec<PendingWithdrawal>> {
    #[derive(QueryableByName)]
    struct Row {
        #[diesel(sql_type = Text)]
        request_id: String,
        #[diesel(sql_type = BigInt)]
        expiry: i64,
    }
    let rows = diesel::sql_query(
        "SELECT request_id, expiry FROM withdrawal_attempts
         WHERE absent = 0 AND outflow_id IS NULL AND profile = ? AND pool = ? AND destination = ?
         AND (rtrim(ic_url, '/'), lending_canister) = (
             SELECT rtrim(ic_url, '/'), lending_canister FROM withdrawal_attempts WHERE request_id = ?
         ) ORDER BY expiry, request_id",
    )
    .bind::<Text, _>(request.key.profile.to_text())
    .bind::<Text, _>(request.key.pool.to_text())
    .bind::<Text, _>(request.destination.to_text())
    .bind::<Text, _>(request.id.to_string())
    .load::<Row>(conn)?;
    let id = request.id.to_string();
    let group = rows
        .chunk_by(|a, b| b.expiry.saturating_sub(a.expiry) <= CLOCK_MARGIN_SECS + WITHDRAW_LOOKBACK_SECS)
        .find(|group| group.iter().any(|row| row.request_id == id));
    let Some(group) = group.filter(|group| group.len() > 1) else {
        return Ok(vec![]);
    };
    let mut amounts = amounts(conn, request.key)?;
    let mut pending = Vec::new();
    for row in group {
        let id = row.request_id.parse::<RequestId>()?;
        let Some((expiry, amount)) = amounts.remove(&id) else {
            return Ok(vec![]);
        };
        anyhow::ensure!(expiry == u64::try_from(row.expiry)?, "withdrawal expiry changed");
        if id == *request.id {
            anyhow::ensure!(
                Some(expiry) == request.expiry && amount == *request.amount,
                "withdrawal request changed"
            );
        }
        pending.push(PendingWithdrawal { id, expiry, amount });
    }
    Ok(pending)
}

impl SqliteWalStore {
    /// Resumes an exact batch match after a restart between assigning IDs and settling a holding.
    pub(crate) fn bound_withdrawal(&self, request: &WithdrawalAttempt<'_>) -> Result<Option<WithdrawAccepted>> {
        #[derive(QueryableByName)]
        struct Binding {
            #[diesel(sql_type = Text)]
            outflow_id: String,
            #[diesel(sql_type = BigInt)]
            accepted_at: i64,
        }
        let Some(expiry) = request.expiry.and_then(|expiry| i64::try_from(expiry).ok()) else {
            return Ok(None);
        };
        let mut conn = self.get_conn()?;
        let binding = diesel::sql_query(
            "SELECT outflow_id, accepted_at FROM withdrawal_attempts
             WHERE request_id = ? AND absent = 0 AND outflow_id IS NOT NULL AND accepted_at IS NOT NULL
             AND profile = ? AND pool = ? AND destination = ? AND expiry = ?",
        )
        .bind::<Text, _>(request.id.to_string())
        .bind::<Text, _>(request.key.profile.to_text())
        .bind::<Text, _>(request.key.pool.to_text())
        .bind::<Text, _>(request.destination.to_text())
        .bind::<BigInt, _>(expiry)
        .get_result::<Binding>(&mut conn)
        .optional()?;
        let Some(binding) = binding else { return Ok(None) };
        let Some((expiry, amount)) = amounts(&mut conn, request.key)?.remove(request.id) else {
            return Ok(None);
        };
        anyhow::ensure!(
            Some(expiry) == request.expiry && amount == *request.amount,
            "withdrawal request changed"
        );
        Ok(Some(WithdrawAccepted {
            accepted_at: Some(binding.accepted_at),
            outflow_id: binding.outflow_id,
            amount,
        }))
    }

    pub(crate) fn overlapping_withdrawals(&self, request: &WithdrawalAttempt<'_>) -> Result<Vec<PendingWithdrawal>> {
        self.get_conn()?.transaction(|conn| overlapping(conn, request))
    }

    /// Reserves each outflow once before any member resumes normal settlement.
    pub(crate) fn bind_withdrawals(
        &self,
        request: &WithdrawalAttempt<'_>,
        pending: &[PendingWithdrawal],
        outflows: &[WithdrawAccepted],
    ) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            anyhow::ensure!(
                pending.len() > 1 && pending.len() == outflows.len() && overlapping(conn, request)? == pending,
                "withdrawal group changed"
            );
            for (attempt, outflow) in pending.iter().zip(outflows) {
                anyhow::ensure!(
                    attempt.covers(outflow)
                        && attempt.amount == outflow.amount
                        && !outflow.outflow_id.trim().is_empty(),
                    "withdrawal differs from the signed request"
                );
                let changed = diesel::sql_query(
                    "UPDATE withdrawal_attempts SET outflow_id = ?, accepted_at = ?
                     WHERE request_id = ? AND absent = 0 AND outflow_id IS NULL",
                )
                .bind::<Text, _>(&outflow.outflow_id)
                .bind::<Nullable<BigInt>, _>(outflow.accepted_at)
                .bind::<Text, _>(attempt.id.to_string())
                .execute(conn)?;
                anyhow::ensure!(changed == 1, "withdrawal is no longer pending");
            }
            Ok(())
        })
    }
}
