use anyhow::{Context, Result};
use candid::Nat;
use diesel::{
    prelude::*,
    sql_types::{BigInt, Bool, Integer, Text},
};
use ic_agent::agent::signed::SignedUpdate;
use liquidium_pipeline_connectors::lending::saved_supply_authorization;
use liquidium_pipeline_core::types::protocol_types::{LiquidationResult, LiquidationStatus};

use crate::{
    executors::executor::ExecutorRequest,
    liquidation::{
        funding_policy::SelectedFunding,
        share_position_adapter::SharePosition,
        supply_reservations::{SupplyCapacity, SupplyPositionKey},
    },
};

use super::{
    LiquidationIntentStatus,
    liquidation_intake::{IntentScope, OpenIntent, open_intents},
    sqlite::SqliteWalStore,
    supply_records::{earmarked_shares, manual_claims, record_attempt},
};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SupplyJournalBlock {
    #[error("supply reservation requires a supply-funded request")]
    WalletRequest,
    #[error("signed supply ingress does not match the reservation request")]
    IngressMismatch,
    #[error("supply receipt does not match the reservation for intent {intent_id}")]
    ReceiptMismatch { intent_id: String },
    #[error("the journal changed during the position read for {position:?}")]
    PositionChanged { position: SupplyPositionKey },
    #[error("supply position {position:?} still has a pending share change from intent {intent_id}")]
    PendingShareChange {
        position: SupplyPositionKey,
        intent_id: String,
    },
    #[error("withdrawal has no matching share claim for {position:?}")]
    InvalidWithdrawalClaim { position: SupplyPositionKey },
    #[error("supply position {position:?} has collateral whose share count has not been reconciled")]
    UnattributedCollateral { position: SupplyPositionKey },
}

/// Identifies settled debits and held collateral before a confirmed position read.
#[derive(Debug, PartialEq, Eq)]
pub struct SupplyCheckpoint {
    pub(crate) key: SupplyPositionKey,
    pub(crate) settled: i64,
    pub(crate) held: Nat,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct SupplyClaim {
    offered_native: String,
    reserved_shares: String,
}

fn funding_position(request: &ExecutorRequest) -> Option<SupplyPositionKey> {
    let SelectedFunding::Supply { profile } = request.funding else {
        return None;
    };
    Some(SupplyPositionKey {
        profile,
        pool: request.liquidation.debt_pool_id,
    })
}

pub(super) fn validate_request(request: &ExecutorRequest, update: &SignedUpdate) -> Result<SupplyPositionKey> {
    let key = funding_position(request).ok_or(SupplyJournalBlock::WalletRequest)?;
    let data = saved_supply_authorization(update.canister_id, update)?.data;
    if data.funding_profile != key.profile
        || data.liquidation != request.liquidation
        || data.min_collateral_amount != request.min_collateral_amount
    {
        return Err(SupplyJournalBlock::IngressMismatch.into());
    }
    Ok(key)
}

/// Returns false only when the dry-run journal predates all supply reservations.
fn has_supply_journal(conn: &mut SqliteConnection) -> Result<bool> {
    use diesel::dsl::sql;

    Ok(diesel::select(sql::<Bool>(
        "EXISTS (SELECT 1 FROM pragma_table_info('liquidation_intents') WHERE name = 'scope_json')",
    ))
    .get_result(conn)?)
}

impl SqliteWalStore {
    /// Lists held collateral and pending claims in share units for operator review.
    pub(crate) fn position_details(&self, key: SupplyPositionKey) -> Result<String> {
        let mut conn = self.get_conn()?;
        let held = earmarked_shares(&mut conn, key)?
            .map(|v| v.to_string())
            .unwrap_or_else(|| "unknown".into());
        let withdrawals = manual_claims(&mut conn, key)?;
        let mut details = format!("Shares held {held} · pending withdrawals {withdrawals}");
        for entry in open_intents(&mut conn)? {
            if entry.scope.spends(key)
                && let Some(claim) = entry.scope.supply_claim
            {
                details.push_str(&format!(" · claimed {} by {}", claim.reserved_shares, entry.id));
            }
        }
        Ok(details)
    }

    /// Returns advisory capacity for strategy sizing and leaves authorization to the intake transaction.
    pub(crate) fn funding_position_snapshot(
        &self,
        key: SupplyPositionKey,
        mut position: SharePosition,
    ) -> Result<SharePosition> {
        self.get_conn()?.transaction(|conn| {
            if self.is_read_only() && !has_supply_journal(conn)? {
                return Ok(position);
            }
            let open = open_intents(conn)?;
            let capacity = capacity(conn, key, &position, &open, None)?;
            position.shares = capacity.available_shares().clone();
            Ok(position)
        })
    }

    /// Retries a stale position read before deciding whether the requested amount fits.
    pub(crate) fn withdrawal_capacity(
        &self,
        before: &SupplyCheckpoint,
        position: &SharePosition,
    ) -> Result<SupplyCapacity> {
        self.get_conn()?.transaction(|conn| {
            let open = open_intents(conn)?;
            capacity(conn, before.key, position, &open, Some(before))
        })
    }

    pub(crate) fn position_checkpoint(&self, key: SupplyPositionKey) -> Result<SupplyCheckpoint> {
        self.get_conn()?.transaction(|conn| checkpoint(conn, key))
    }
}

/// Counts completed debits because they can disappear from the claims during a position read.
fn checkpoint(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<SupplyCheckpoint> {
    #[derive(QueryableByName)]
    struct Settled {
        #[diesel(sql_type = BigInt)]
        count: i64,
    }
    let settled = diesel::sql_query(
        "SELECT
         (SELECT COUNT(*) FROM liquidation_intents WHERE status = ?3
          AND CASE WHEN json_valid(scope_json) THEN
          (json_extract(scope_json,'$.debt_pool') = ?1 AND json_extract(scope_json,'$.funding.Supply.profile') = ?2)
          OR (json_extract(scope_json,'$.collateral_pool') = ?1 AND json_extract(scope_json,'$.receiver') = ?2) END) +
         (SELECT COUNT(*) FROM supply_operations WHERE pool = ?1
          AND CASE WHEN json_valid(state_json) THEN json_extract(state_json,'$.withdrawal_claim[0]') = ?2
          AND json_type(state_json,'$.phase.Withdrawing') IS NULL
          AND json_type(state_json,'$.phase.NeedsReview.previous.Withdrawing') IS NULL END) AS count",
    )
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Integer, _>(LiquidationIntentStatus::Accepted as i32)
    .get_result::<Settled>(conn)?;
    Ok(SupplyCheckpoint {
        key,
        settled: settled.count,
        held: held_shares(conn, key)?,
    })
}

fn held_shares(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<Nat> {
    earmarked_shares(conn, key)?.ok_or_else(|| SupplyJournalBlock::UnattributedCollateral { position: key }.into())
}

/// Rechecks claims inside the write transaction so concurrent offers can share the unused balance.
fn capacity(
    conn: &mut SqliteConnection,
    key: SupplyPositionKey,
    position: &SharePosition,
    open: &[OpenIntent],
    before: Option<&SupplyCheckpoint>,
) -> Result<SupplyCapacity> {
    let reserved = reserved_shares(conn, key, open, before)?;
    Ok(SupplyCapacity::from_position(position, &reserved))
}

fn reserved_shares(
    conn: &mut SqliteConnection,
    key: SupplyPositionKey,
    open: &[OpenIntent],
    before: Option<&SupplyCheckpoint>,
) -> Result<Nat> {
    let mut total = match before {
        Some(before) => {
            if checkpoint(conn, key)? != *before {
                return Err(SupplyJournalBlock::PositionChanged { position: key }.into());
            }
            before.held.clone()
        }
        None => held_shares(conn, key)?,
    };
    total += manual_claims(conn, key)?;
    for entry in open {
        if entry.scope.credits(key) || (entry.scope.spends(key) && entry.scope.supply_claim.is_none()) {
            return Err(SupplyJournalBlock::PendingShareChange {
                position: key,
                intent_id: entry.id.clone(),
            }
            .into());
        }
        if entry.scope.spends(key)
            && let Some(claim) = &entry.scope.supply_claim
        {
            total += Nat::parse(claim.reserved_shares.as_bytes()).context("decode reserved supply shares")?;
        }
    }
    Ok(total)
}

/// Checks the first withdrawal claim before sending and preserves it on rechecks.
pub(super) fn reserve_withdrawal(
    conn: &mut SqliteConnection,
    saved: &crate::liquidation::supply_service::SupplyOperation,
    operation: &crate::liquidation::supply_service::SupplyOperation,
    before: Option<&SupplyCheckpoint>,
) -> Result<()> {
    use crate::liquidation::supply_service::SupplyPhase;
    let SupplyPhase::Withdrawing {
        profile,
        shares_before,
        expiry,
        ..
    } = &operation.phase
    else {
        return Ok(());
    };
    let key = SupplyPositionKey {
        profile: *profile,
        pool: operation.request.pool,
    };
    let invalid = || SupplyJournalBlock::InvalidWithdrawalClaim { position: key };
    let (_, amount) = operation
        .withdrawal_claim
        .as_ref()
        .filter(|(owner, shares)| owner == profile && shares != &0u8)
        .ok_or_else(invalid)?;
    if saved.withdrawal_claim.is_some() {
        anyhow::ensure!(
            before.is_none()
                && saved.withdrawal_claim == operation.withdrawal_claim
                && saved.withdrawal_ingress == operation.withdrawal_ingress,
            invalid()
        );
        return Ok(());
    }
    let before = before.ok_or_else(invalid)?;
    let open = open_intents(conn)?;
    let reserved = reserved_shares(conn, key, &open, Some(before))?;
    let shares_before = shares_before.as_ref().ok_or_else(invalid)?;
    anyhow::ensure!(reserved + amount.clone() <= *shares_before, invalid());
    let id = operation.withdrawal_ingress.ok_or_else(invalid)?;
    record_attempt(
        conn,
        id,
        key,
        operation.owner,
        *expiry,
        &crate::persistance::WithdrawalNetwork {
            ic_url: saved.ic_url.clone(),
            lending_canister: saved.lending_canister,
        },
    )
}

/// Calculates the share limit once inside the transaction that saves the signed request.
pub(super) fn claim_for_offer(
    conn: &mut SqliteConnection,
    open: &[OpenIntent],
    key: SupplyPositionKey,
    position: &SharePosition,
    offered_native: &Nat,
    before: &SupplyCheckpoint,
) -> Result<SupplyClaim> {
    let required = capacity(conn, key, position, open, Some(before))?.shares_for_offer(offered_native)?;
    Ok(SupplyClaim {
        offered_native: offered_native.0.to_string(),
        reserved_shares: required.0.to_string(),
    })
}

/// Checks the accepted burn against the original signed offer.
pub(super) fn validate_accepted_debit(
    conn: &mut SqliteConnection,
    intent_id: &str,
    request: &ExecutorRequest,
    liquidation: &LiquidationResult,
) -> Result<()> {
    #[derive(QueryableByName)]
    struct Evidence {
        #[diesel(sql_type = diesel::sql_types::Nullable<Text>)]
        scope_json: Option<String>,
    }
    let row = diesel::sql_query("SELECT scope_json FROM liquidation_intents WHERE intent_id = ?")
        .bind::<Text, _>(intent_id)
        .get_result::<Evidence>(conn)?;
    let scope = row
        .scope_json
        .as_deref()
        .map(serde_json::from_str::<IntentScope>)
        .transpose()?;
    let Some(IntentScope {
        funding: source,
        debt_pool,
        supply_claim: Some(claim),
        ..
    }) = scope
    else {
        return Ok(());
    };

    let mismatched = || SupplyJournalBlock::ReceiptMismatch {
        intent_id: intent_id.to_owned(),
    };
    let key = funding_position(request).ok_or_else(mismatched)?;
    let funding = liquidation.supply_funding.as_ref().ok_or_else(mismatched)?;
    let offer = Nat::parse(claim.offered_native.as_bytes()).context("decode reserved native offer")?;
    if source != request.funding
        || debt_pool != key.pool
        || funding.funding_profile != key.profile
        || request.liquidation.debt_amount != offer
        || liquidation.amounts.debt_repaid == 0u8
        || liquidation.amounts.debt_repaid > offer
        || funding.burned_supply_shares == 0u8
        || matches!(liquidation.status, LiquidationStatus::FailedLiquidation(_))
    {
        return Err(mismatched().into());
    }

    let reserved = Nat::parse(claim.reserved_shares.as_bytes()).context("decode reserved supply shares")?;
    let burned = &funding.burned_supply_shares;
    if burned > &reserved {
        tracing::warn!(%intent_id, profile = %key.profile, pool = %key.pool, %burned, %reserved,
            "Confirmed liquidation burned more shares than reserved");
    }
    Ok(())
}
