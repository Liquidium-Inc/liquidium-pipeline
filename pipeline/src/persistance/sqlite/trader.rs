//! Reads Trader claims from the existing result and deposit journals.
use super::{SqliteWalStore, models::LiquidationResultRow as Row, schema::liquidation_results as tbl};
use crate::{
    accounting::{
        trader::{AdmissionError, Shortfall, TraderJournal, check_receiver, committed, debit},
        wallet::{Debit, DebitId, Wallet, WalletFunds, WalletHold},
    },
    executors::executor::ExecutorRequest,
    liquidation::supply_service::SupplyRequest,
    persistance::{
        FinalizerMetaPayload, LiqMetaWrapper, LiqResultRecord, RecoverySweepStatus, ResultStatus, LiquidationIntentStatus, main_transfers,
        now_secs,
    },
    wal::decode_receipt_wrapper,
};
use anyhow::{Result, ensure};
use candid::Principal;
use diesel::prelude::*;

/// Refuses a manual send while any Trader action is outstanding, even before a route claims its funds.
pub(in crate::persistance) fn ensure_idle(conn: &mut SqliteConnection, current_deposit: Option<&str>) -> Result<()> {
    use diesel::sql_types::{Integer, Nullable, Text};
    #[derive(QueryableByName)]
    struct Request {
        #[diesel(sql_type = Text)]
        id: String,
        #[diesel(sql_type = Integer)]
        status: i32,
        #[diesel(sql_type = Text)]
        request_json: String,
    }
    let requests = diesel::sql_query(
        "SELECT intent_id AS id, status, request_json FROM liquidation_intents
        WHERE status IN (?, ?, ?)",
    )
    .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
    .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
    .bind::<Integer, _>(LiquidationIntentStatus::WalletPending as i32)
    .load::<Request>(conn)?;
    for request in requests {
        let idle = if request.status == LiquidationIntentStatus::WalletPending as i32 {
            serde_json::from_str::<main_transfers::SendScope>(&request.request_json)
                .is_ok_and(|scope| scope.source != main_transfers::SendSource::Trader)
        } else {
            serde_json::from_str::<ExecutorRequest>(&request.request_json).is_ok_and(|req| req.swap_args.is_none())
        };
        ensure!(idle, WalletHold::TraderBusy(request.id));
    }
    #[derive(QueryableByName)]
    struct Deposit {
        #[diesel(sql_type = Text)]
        operation_id: String,
        #[diesel(sql_type = Text)]
        state_json: String,
    }
    #[derive(serde::Deserialize)]
    struct Scope {
        request: SupplyRequest,
    }
    let deposits = diesel::sql_query(
        "SELECT operation_id, state_json FROM supply_operations WHERE active = 1 AND operation_id IS NOT ?",
    )
    .bind::<Nullable<Text>, _>(current_deposit)
    .load::<Deposit>(conn)?;
    for saved in deposits {
        let op = serde_json::from_str::<Scope>(&saved.state_json)
            .map_err(|_| WalletHold::TraderBusy(saved.operation_id))?
            .request;
        ensure!(!op.action.uses_trader(), WalletHold::TraderBusy(op.id));
    }
    let rows = tbl::table
        .filter(tbl::status.ne_all([ResultStatus::Succeeded as i32, ResultStatus::FailedPermanent as i32]))
        .load::<Row>(conn)?;
    for saved in rows {
        let row = SqliteWalStore::from_row(saved);
        let meta = decode_receipt_wrapper(&row)
            .ok()
            .flatten()
            .ok_or_else(|| WalletHold::TraderBusy(row.id.clone()))?;
        if let Some(saved) = &meta.meta_v2
            && let FinalizerMetaPayload::RecoverySweep(sweep) = &saved.payload
            && matches!(
                sweep.status,
                RecoverySweepStatus::Completed | RecoverySweepStatus::Rejected
            )
            && saved.validate().is_ok()
        {
            continue;
        }
        ensure!(
            meta.receipt.request.swap_args.is_none() && !committed(&meta),
            WalletHold::TraderBusy(row.id)
        );
    }
    Ok(())
}

impl SqliteWalStore {
    pub(crate) fn ensure_trader_idle(&self) -> Result<()> {
        self.get_conn()?.transaction(|conn| ensure_idle(conn, None))
    }
}

/// Invalidates a read across terminal writes because a route can also spend an intermediate token.
pub(in crate::persistance) fn claims(conn: &mut SqliteConnection, ledger: Principal) -> Result<(Vec<Debit>, i64)> {
    let settled = tbl::table
        .filter(tbl::status.eq_any([ResultStatus::Succeeded as i32, ResultStatus::FailedPermanent as i32]))
        .count()
        .get_result(conn)?;
    // Counts only committed routes and preserves scope checks for unreadable history.
    let rows = tbl::table
        .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
            "CASE WHEN json_valid(meta_json) THEN json_extract(meta_json, '$.meta_v2') IS NOT NULL
            OR json_extract(meta_json, '$.venue_execution') IS NOT NULL OR json_array_length(meta_json, '$.meta') > 0
            ELSE TRUE END",
        ))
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
        if let Some(amount) = debit(&meta, ledger) {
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
            .map_err(AdmissionError::Invalid)?
            .ok_or_else(|| AdmissionError::Invalid("missing swap receipt".into()))?;
        ensure!(
            !committed(&meta) && matches!(row.status, ResultStatus::Enqueued | ResultStatus::FailedRetryable),
            AdmissionError::Changed
        );
        let (status, error, updated) = match state {
            Shortfall::Waiting(at) => {
                meta.shortfall_since = Some(at);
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
        ensure!(changed == 1, AdmissionError::Changed);
        Ok(())
    }

    fn commit_swap(
        &self,
        row: &mut LiqResultRecord,
        plan: &LiqMetaWrapper,
        trader: Principal,
        funds: &WalletFunds,
    ) -> Result<()> {
        self.ensure_writable()?;
        let meta = decode_receipt_wrapper(row)
            .map_err(AdmissionError::Invalid)?
            .ok_or_else(|| AdmissionError::Invalid("missing swap receipt".into()))?;
        check_receiver(&meta, trader)?;
        let ledger = crate::liquidation::share_position_adapter::ledger_of(&meta.receipt.request.collateral_asset)
            .map_err(AdmissionError::Invalid)?;
        let result = meta
            .receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| AdmissionError::Invalid("missing liquidation".into()))?;
        let budget = &result.amounts.collateral_received;
        let token = &meta.receipt.request.collateral_asset;
        let matches_budget = match plan.meta_v2.as_ref().map(|saved| &saved.payload) {
            Some(FinalizerMetaPayload::MultiVenueSwap(swap)) => {
                &swap.plan.total_pay.token == token && &swap.plan.total_pay.value == budget
            }
            Some(FinalizerMetaPayload::RecoverySweep(sweep)) => {
                let amount = crate::utils::nat_saturating_sub(budget, &token.fee());
                sweep.liquidation_id == row.id
                    && &sweep.amount.token == token
                    && sweep.amount.value == amount
                    && if amount == 0u8 {
                        sweep.status == RecoverySweepStatus::Completed
                    } else {
                        sweep.status == RecoverySweepStatus::ReadyToSubmit
                    }
            }
            None => false,
        };
        ensure!(
            matches!(row.status, ResultStatus::Enqueued | ResultStatus::FailedRetryable)
                && result.id.to_string() == row.id
                && meta.receipt.request.swap_args.is_some()
                && !committed(&meta)
                && matches_budget
                && serde_json::to_vec(&meta.receipt)? == serde_json::to_vec(&plan.receipt)?
                && meta
                    .share_holding
                    .as_ref()
                    .is_none_or(|holding| holding.withdrawals.iter().all(|slice| {
                        slice.destination == trader && slice.ledger == ledger && slice.pool == holding.pool
                    }))
                && *budget != 0u8
                && debit(plan, ledger).is_some_and(|amount| amount <= *budget),
            AdmissionError::Invalid("swap budget differs from receipt".into())
        );
        let encoded = serde_json::to_string(plan)?;
        let now = now_secs();
        self.get_conn()?.immediate_transaction(|conn| -> Result<()> {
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
                tbl::meta_json.eq(&encoded),
                tbl::error_count.eq(0),
                tbl::updated_at.eq(now),
            ))
            .execute(conn)?;
            ensure!(changed == 1, AdmissionError::Changed);
            Ok(())
        })?;
        row.meta_json = encoded;
        row.updated_at = now;
        row.error_count = 0;
        row.status = ResultStatus::InFlight;
        Ok(())
    }
}
