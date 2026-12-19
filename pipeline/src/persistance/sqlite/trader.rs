//! Reads Trader claims from the existing result and deposit journals.
use super::{SqliteWalStore, models::LiquidationResultRow as Row, schema::liquidation_results as tbl};
use crate::{
    accounting::{
        trader::{Shortfall, TraderJournal, committed, debit},
        wallet::{Debit, DebitId, Wallet, WalletFunds},
    },
    persistance::{LiqResultRecord, ResultStatus, main_transfers, now_secs},
    wal::decode_receipt_wrapper,
};
use anyhow::{Result, ensure};
use candid::{Nat, Principal};
use diesel::prelude::*;

/// Invalidates a read across terminal writes because a route can also spend an intermediate token.
pub(in crate::persistance) fn claims(conn: &mut SqliteConnection, ledger: Principal) -> Result<(Vec<Debit>, i64)> {
    let settled = tbl::table
        .filter(tbl::status.eq_any([ResultStatus::Succeeded as i32, ResultStatus::FailedPermanent as i32]))
        .count()
        .get_result(conn)?;
    // Skips queued share budgets until admission creates their first debit.
    let rows = tbl::table
        .filter(
            diesel::dsl::sql::<diesel::sql_types::Bool>("(status = ")
                .bind::<diesel::sql_types::Integer, _>(ResultStatus::InFlight as i32)
                .sql(
                    " OR CASE WHEN json_valid(meta_json) THEN
            json_extract(meta_json, '$.share_holding') IS NULL OR json_extract(meta_json, '$.meta_v2') IS NOT NULL
            OR json_extract(meta_json, '$.venue_execution') IS NOT NULL OR json_array_length(meta_json, '$.meta') > 0
            ELSE TRUE END)",
                ),
        )
        .filter(
            tbl::status.eq_any(
                [
                    ResultStatus::InFlight,
                    ResultStatus::FailedRetryable,
                    ResultStatus::Enqueued,
                    ResultStatus::WaitingCollateral,
                    ResultStatus::WaitingProfit,
                    ResultStatus::OperatorRequired,
                    ResultStatus::Unresumable,
                ]
                .map(|s| s as i32),
            ),
        )
        .load::<Row>(conn)?;
    let mut debits = Vec::new();
    for stored in rows {
        let row = SqliteWalStore::from_row(stored);
        let Ok(Some(meta)) = decode_receipt_wrapper(&row) else {
            #[derive(diesel::QueryableByName)]
            struct Scope {
                #[diesel(sql_type = diesel::sql_types::Integer)]
                matches: i32,
            }
            let scope = diesel::sql_query(
                "SELECT COUNT(*) AS matches FROM liquidation_intents
                WHERE liquidation_id = ? AND CASE WHEN json_valid(request_json)
                THEN json_extract(request_json, '$.collateral_asset.Icp.ledger') = ? END",
            )
            .bind::<diesel::sql_types::Text, _>(&row.id)
            .bind::<diesel::sql_types::Text, _>(ledger.to_text())
            .get_result::<Scope>(conn)?;
            ensure!(
                scope.matches == 0,
                crate::accounting::wallet::WalletHold::Unverified(ledger)
            );
            continue;
        };
        if let Some(amount) = debit(&meta, row.status, ledger) {
            debits.push(Debit {
                id: DebitId::Swap(row.id),
                amount,
            });
        }
    }
    Ok((debits, settled))
}

impl TraderJournal for SqliteWalStore {
    fn shortfall(&self, row: &LiqResultRecord, state: Shortfall) -> Result<()> {
        self.ensure_writable()?;
        let mut meta = decode_receipt_wrapper(row)
            .map_err(anyhow::Error::msg)?
            .ok_or_else(|| anyhow::anyhow!("missing swap receipt"))?;
        ensure!(
            !committed(&meta) && matches!(row.status, ResultStatus::Enqueued | ResultStatus::FailedRetryable),
            "swap is no longer waiting"
        );
        let holding = meta
            .share_holding
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("missing swap holding"))?;
        let (status, error, updated) = match state {
            Shortfall::Waiting(at) => {
                holding.shortfall_since = Some(at);
                (row.status, row.last_error.clone(), row.updated_at)
            }
            Shortfall::Park(details) => (ResultStatus::OperatorRequired, Some(details), now_secs()),
        };
        let changed = diesel::update(
            tbl::table
                .find(&row.id)
                .filter(tbl::status.eq(row.status as i32))
                .filter(tbl::meta_json.eq(&row.meta_json)),
        )
        .set((
            tbl::status.eq(status as i32),
            tbl::last_error.eq(error),
            tbl::meta_json.eq(serde_json::to_string(&meta)?),
            tbl::updated_at.eq(updated),
        ))
        .execute(&mut self.get_conn()?)?;
        ensure!(changed == 1, "swap changed during shortfall check");
        Ok(())
    }

    fn start_swap(
        &self,
        row: &LiqResultRecord,
        trader: Principal,
        ledger: Principal,
        budget: &Nat,
        funds: &WalletFunds,
    ) -> Result<()> {
        self.ensure_writable()?;
        let mut meta = decode_receipt_wrapper(row)
            .map_err(anyhow::Error::msg)?
            .ok_or_else(|| anyhow::anyhow!("missing swap receipt"))?;
        ensure!(
            matches!(row.status, ResultStatus::Enqueued | ResultStatus::FailedRetryable)
                && crate::wal::liq_id_from_receipt(&meta.receipt).map_err(anyhow::Error::msg)? == row.id
                && !committed(&meta)
                && meta
                    .share_holding
                    .as_ref()
                    .is_some_and(|holding| holding.withdrawals.iter().all(|slice| {
                        slice.destination == trader && slice.ledger == ledger && slice.pool == holding.pool
                    }))
                && *budget != 0u8
                && debit(&meta, ResultStatus::InFlight, ledger).as_ref() == Some(budget),
            "swap budget differs from receipt"
        );
        if let Some(holding) = meta.share_holding.as_mut() {
            holding.shortfall_since = None;
        }
        self.get_conn()?.immediate_transaction(|conn| {
            let wallet = Wallet::Trader(trader);
            let current = main_transfers::obligations(conn, wallet, ledger)?;
            funds.check(wallet, ledger, &current, budget)?;
            let changed = diesel::update(
                tbl::table
                    .find(&row.id)
                    .filter(tbl::status.eq(row.status as i32))
                    .filter(tbl::attempt.eq(row.attempt))
                    .filter(tbl::meta_json.eq(&row.meta_json)),
            )
            .set((
                tbl::status.eq(ResultStatus::InFlight as i32),
                tbl::meta_json.eq(serde_json::to_string(&meta)?),
                tbl::updated_at.eq(now_secs()),
            ))
            .execute(conn)?;
            ensure!(changed == 1, "swap changed during admission");
            Ok(())
        })
    }
}
