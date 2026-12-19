//! Checks ledger payout attribution while saving a completed manual withdrawal.
use anyhow::Result;
use diesel::{
    OptionalExtension, QueryableByName, RunQueryDsl, SqliteConnection,
    sql_types::{Nullable, Text},
};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;

use crate::liquidation::supply_service::{SupplyAction, SupplyOperation, SupplyPhase};

#[derive(Debug, thiserror::Error, QueryableByName)]
#[error("withdrawal payout block or outflow memo already belongs to supply operation {operation_id}")]
pub(crate) struct SupplyPayoutConflict {
    #[diesel(sql_type = Text)]
    pub(crate) operation_id: String,
}

/// Refuses a reused block on the same ledger or a memo naming another withdrawal from this pool.
pub(super) fn verify_payout_attribution(conn: &mut SqliteConnection, operation: &SupplyOperation) -> Result<()> {
    let (SupplyAction::Withdraw, SupplyPhase::Completed { receipt }, Some(ChainToken::Icp { ledger, .. })) =
        (&operation.request.action, &operation.phase, &operation.token)
    else {
        return Ok(());
    };
    let memo = operation
        .withdrawal_payout
        .as_ref()
        .and_then(|payout| std::str::from_utf8(payout.memo.as_deref()?).ok());
    let existing = diesel::sql_query(
        "WITH withdrawals AS (
             SELECT operation_id, pool, CASE WHEN json_valid(state_json) THEN state_json END AS state
             FROM supply_operations WHERE operation_id != ?
         )
         SELECT operation_id FROM withdrawals
         WHERE json_extract(state, '$.request.action') = 'Withdraw'
           AND json_extract(state, '$.ic_url') = ?
           AND json_extract(state, '$.token.Icp.ledger') = ?
           AND (json_extract(state, '$.phase.Completed.receipt') = ?
             OR (pool = ? AND COALESCE(
                 json_extract(state, '$.phase.AwaitingPayout.outflow_id'),
                 json_extract(state, '$.phase.NeedsReview.previous.AwaitingPayout.outflow_id'),
                 json_extract(state, '$.withdrawal_payout.outflow_id')
             ) = ?))
         LIMIT 1",
    )
    .bind::<Text, _>(&operation.request.id)
    .bind::<Text, _>(&operation.ic_url)
    .bind::<Text, _>(ledger.to_text())
    .bind::<Text, _>(receipt)
    .bind::<Text, _>(operation.request.pool.to_text())
    .bind::<Nullable<Text>, _>(memo)
    .get_result::<SupplyPayoutConflict>(conn)
    .optional()?;
    match existing {
        Some(conflict) => Err(conflict.into()),
        None => Ok(()),
    }
}
