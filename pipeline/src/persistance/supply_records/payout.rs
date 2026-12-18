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
    let saved = diesel::sql_query(
        "SELECT owner_id AS operation_id FROM payout_members
         WHERE network = ? AND ledger = ? AND block = ?
         ORDER BY owner_id = ? DESC LIMIT 1",
    )
    .bind::<Text, _>(&operation.ic_url)
    .bind::<Text, _>(ledger.to_text())
    .bind::<Text, _>(receipt)
    .bind::<Text, _>(&operation.request.id)
    .get_result::<SupplyPayoutConflict>(conn)
    .optional()?;
    if let Some(saved) = saved {
        if saved.operation_id == operation.request.id {
            return Ok(());
        }
        return Err(saved.into());
    }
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

use super::{JsonRow, LiqMetaWrapper, ResultStatus, SqliteWalStore};
use crate::{
    liquidation::{
        supply_service::WithdrawalPayout,
        withdrawal_payout::{PayoutQuery, sweep::Contribution},
    },
    persistance::OpenWithdraw,
};
use candid::Principal;
use diesel::sql_types::Integer;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;

#[derive(QueryableByName)]
struct Held {
    #[diesel(sql_type = Integer)]
    pending: i32,
    #[diesel(sql_type = Text)]
    liq_id: String,
    #[diesel(sql_type = Text)]
    meta_json: String,
}

enum Recipient {
    Closed(String),
    Manual(SupplyOperation),
    Watcher(String, LiqMetaWrapper),
}

impl Recipient {
    fn id(&self) -> &str {
        match self {
            Self::Manual(op) => &op.request.id,
            Self::Watcher(id, _) | Self::Closed(id) => id,
        }
    }

    fn settle(self, conn: &mut SqliteConnection, block: &str, part: Contribution, outflow: String) -> Result<()> {
        let changed = match self {
            Self::Closed(_) => return Ok(()),
            Self::Manual(mut op) => {
                let token = op
                    .token
                    .clone()
                    .ok_or_else(|| anyhow::anyhow!("missing payout token"))?;
                op.note = Some(ChainTokenAmount::from_raw(token, part.net).formatted());
                op.withdrawal_payout = Some(WithdrawalPayout {
                    outflow_id: outflow,
                    memo: part.input.memo,
                });
                op.phase = SupplyPhase::Completed { receipt: block.into() };
                diesel::sql_query(
                    "UPDATE supply_operations SET active = 0, state_json = ? WHERE operation_id = ? AND active = 1",
                )
                .bind::<Text, _>(serde_json::to_string(&op)?)
                .bind::<Text, _>(&op.request.id)
                .execute(conn)?
            }
            Self::Watcher(id, mut meta) => {
                let holding = meta.share_holding.as_mut().expect("verified holding");
                holding.arrived += part.net;
                holding.open = None;
                holding.last_note = None;
                holding.next_try_at = 0;
                diesel::sql_query("UPDATE liquidation_results SET meta_json = ?, status = ?, last_error = NULL, updated_at = ? WHERE liq_id = ?")
                    .bind::<Text, _>(serde_json::to_string(&meta)?)
                    .bind::<Integer, _>(ResultStatus::HeldAsShares as i32)
                    .bind::<diesel::sql_types::BigInt, _>(crate::utils::now_ts())
                    .bind::<Text, _>(id)
                    .execute(conn)?
            }
        };
        anyhow::ensure!(changed == 1, "payout recipient changed");
        Ok(())
    }
}

fn payout_recorded(conn: &mut SqliteConnection, network: &str, ledger: Principal, block: &str) -> Result<bool> {
    let used = diesel::sql_query(
        "SELECT owner_id AS operation_id FROM payout_members WHERE network = ?1 AND ledger = ?2 AND block = ?3
         UNION ALL SELECT operation_id FROM supply_operations WHERE active = 0 AND CASE WHEN json_valid(state_json) THEN
         json_extract(state_json, '$.ic_url') = ?1 AND json_extract(state_json, '$.token.Icp.ledger') = ?2
         AND json_extract(state_json, '$.request.action') = 'Withdraw'
         AND json_extract(state_json, '$.phase.Completed.receipt') = ?3 END LIMIT 1",
    )
    .bind::<Text, _>(network)
    .bind::<Text, _>(ledger.to_text())
    .bind::<Text, _>(block)
    .get_result::<SupplyPayoutConflict>(conn)
    .optional()?;
    Ok(used.is_some())
}

impl SqliteWalStore {
    pub(crate) fn payout_recorded(&self, network: &str, ledger: Principal, block: u64) -> Result<bool> {
        payout_recorded(&mut *self.get_conn()?, network, ledger, &block.to_string())
    }

    /// Matches every input against current accepted outflows before settling any member.
    pub(crate) fn settle_payout(
        &self,
        network: &str,
        lending: Principal,
        main: Principal,
        trader: Principal,
        query: &PayoutQuery,
        block: u64,
        parts: Vec<Contribution>,
    ) -> Result<bool> {
        self.ensure_writable()?;
        let ChainToken::Icp { ledger, .. } = &query.token else {
            return Ok(false);
        };
        let block = block.to_string();
        self.get_conn()?.immediate_transaction(|conn| {
            if payout_recorded(conn, network, *ledger, &block)? {
                return Ok(false);
            }
            let mut candidates = Vec::new();
            for row in diesel::sql_query("SELECT state_json FROM supply_operations WHERE pool = ?
                AND (active = 1 OR CASE WHEN json_valid(state_json) THEN
                    json_type(state_json, '$.phase.PayoutUnresolved') = 'object' END)")
                .bind::<Text, _>(query.pool.to_text()).load::<JsonRow>(conn)?
            {
                let op = row.operation()?;
                if op.ic_url != network || op.lending_canister != lending || op.owner != main || main != query.destination
                    || op.token.as_ref().map(ChainToken::asset_id) != Some(query.token.asset_id())
                    || op.request.action != SupplyAction::Withdraw {
                    continue;
                }
                let phase = match &op.phase {
                    SupplyPhase::NeedsReview { previous, .. } => previous.as_ref(),
                    phase => phase,
                };
                match phase {
                    SupplyPhase::AwaitingPayout { amount, outflow_id, after_index } => {
                        candidates.push((outflow_id.clone(), amount.clone(), *after_index, Recipient::Manual(op)));
                    }
                    SupplyPhase::PayoutUnresolved { amount, outflow_id, after_index, .. } => {
                        candidates.push((outflow_id.clone(), amount.clone(), *after_index, Recipient::Closed(op.request.id)));
                    }
                    _ => {}
                }
            }
            for row in diesel::sql_query("SELECT liq_id, meta_json, status IN (?1, ?2) AS pending FROM liquidation_results
                WHERE status IN (?1, ?2) OR CASE WHEN json_valid(meta_json) THEN
                    json_array_length(meta_json, '$.share_holding.unresolved_payouts') > 0 END")
                .bind::<Integer, _>(ResultStatus::HeldAsShares as i32)
                .bind::<Integer, _>(ResultStatus::OperatorRequired as i32).load::<Held>(conn)?
            {
                let Ok(meta) = super::liquidation_metadata(&row.meta_json) else { continue };
                let Some(holding) = &meta.share_holding else { continue };
                let request = &meta.receipt.request;
                let destination = if request.swap_args.is_some() { trader } else { main };
                if holding.pool == query.pool && destination == query.destination
                    && request.collateral_asset.asset_id() == query.token.asset_id()
                {
                    for closed in &holding.unresolved_payouts {
                        candidates.push((
                            closed.outflow_id.clone(),
                            closed.amount.clone(),
                            closed.after_index,
                            Recipient::Closed(row.liq_id.clone()),
                        ));
                    }
                    if row.pending != 0
                        && let Some(OpenWithdraw::Accepted { amount, outflow_id, after_index, .. }) = &holding.open
                    {
                        candidates.push((outflow_id.clone(), amount.clone(), *after_index, Recipient::Watcher(row.liq_id, meta)));
                    }
                }
            }
            let mut members = Vec::new();
            for part in parts {
                let mut matches = candidates.iter().enumerate().filter(|(_, (id, amount, after, _))| {
                    let bytes = id.as_bytes();
                    part.input.memo.as_deref() == Some(&bytes[..bytes.len().min(32)])
                        && part.input.index > *after && part.input.amount.clone() + part.fee.clone() == *amount
                });
                let Some((index, _)) = matches.next() else { return Ok(false) };
                if matches.next().is_some() { return Ok(false); }
                let (outflow, _, _, recipient) = candidates.swap_remove(index);
                members.push((outflow, recipient, part));
            }
            if !members.iter().any(|(id, recipient, _)| id == &query.outflow_id && !matches!(recipient, Recipient::Closed(_))) { return Ok(false); }
            for (outflow, recipient, part) in members {
                diesel::sql_query("INSERT INTO payout_members(network,ledger,block,pool,outflow,input,owner_id,net)
                                   VALUES (?,?,?,?,?,?,?,?)")
                    .bind::<Text, _>(network).bind::<Text, _>(ledger.to_text()).bind::<Text, _>(&block)
                    .bind::<Text, _>(query.pool.to_text()).bind::<Text, _>(&outflow)
                    .bind::<Text, _>(part.input.index.to_string()).bind::<Text, _>(recipient.id())
                    .bind::<Text, _>(part.net.0.to_string()).execute(conn)?;
                recipient.settle(conn, &block, part, outflow)?;
            }
            Ok(true)
        })
    }
}
