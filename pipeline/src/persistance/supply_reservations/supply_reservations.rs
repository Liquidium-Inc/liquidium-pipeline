use anyhow::{Context, Result};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Bool, Integer, Text},
};
use ic_agent::agent::signed::SignedUpdate;
use liquidium_pipeline_connectors::lending::saved_supply_authorization;
use liquidium_pipeline_core::types::protocol_types::{LiquidationResult, LiquidationStatus};

use crate::{
    executors::executor::ExecutorRequest,
    liquidation::{
        funding_policy::SelectedFunding,
        share_position_adapter::SharePosition,
        supply_reservations::{ShareClaim, SupplyCapacity, SupplyPositionKey},
    },
    utils::nat_saturating_sub,
};

use super::{
    liquidation_intake::{IntentScope, OpenIntent, open_intents},
    sqlite::SqliteWalStore,
    supply_records::{earmarked_shares, has_unscoped_holding},
};

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum SupplyJournalBlock {
    #[error("supply reservation requires a supply-funded request")]
    WalletRequest,
    #[error("signed supply ingress does not match the reservation request")]
    IngressMismatch,
    #[error("supply receipt does not match the reservation for intent {intent_id}")]
    ReceiptMismatch { intent_id: String },
    #[error("supply position {position:?} has no reconciled share balance")]
    Uninitialized { position: SupplyPositionKey },
    #[error("supply position {position:?} requires reconciliation after a recorded debit")]
    UnreconciledDebit { position: SupplyPositionKey },
    #[error("supply position {position:?} still has a pending share change from intent {intent_id}")]
    PendingShareChange {
        position: SupplyPositionKey,
        intent_id: String,
    },
    #[error("withdrawal has no matching share claim for {position:?}")]
    InvalidWithdrawalClaim { position: SupplyPositionKey },
    #[error("a deposit is still pending for supply position {position:?}")]
    ManualOperation { position: SupplyPositionKey },
    #[error("supply position {position:?} has collateral whose share count has not been reconciled")]
    UnattributedCollateral { position: SupplyPositionKey },
    #[error("wallet funds on ledger {ledger} are reserved for supply replenishment")]
    WalletProceedsReserved { ledger: Principal },
}

#[derive(QueryableByName)]
struct CeilingRow {
    #[diesel(sql_type = Text)]
    shares: String,
    #[diesel(sql_type = Bool)]
    needs_reconciliation: bool,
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
        "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'liquidation_supply_positions')
         OR EXISTS (SELECT 1 FROM pragma_table_info('liquidation_intents') WHERE name = 'scope_json')",
    ))
    .get_result(conn)?)
}

impl SqliteWalStore {
    /// Lists the free ceiling, held collateral and claims in share units for operator review.
    pub(crate) fn position_details(&self, key: SupplyPositionKey) -> Result<Option<String>> {
        let mut conn = self.get_conn()?;
        let Some(row) = load_ceiling(&mut conn, key)? else {
            return Ok(None);
        };
        let held = earmarked_shares(&mut conn, key)?
            .map(|v| v.to_string())
            .unwrap_or_else(|| "unknown".into());
        let mut details = format!("Share ceiling {} · held {held}", row.shares);
        if row.needs_reconciliation {
            details.push_str(" · requires verification")
        }
        for entry in open_intents(&mut conn)? {
            if entry.scope.spends(key)
                && let Some(claim) = entry.scope.supply_claim
            {
                details.push_str(&format!(" · claimed {} by {}", claim.reserved_shares, entry.id));
            }
        }
        Ok(Some(details))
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
            let ceiling = load_ceiling(conn, key)?;
            let needs_read = ceiling.as_ref().is_none_or(|row| row.needs_reconciliation);
            if needs_read && has_unscoped_holding(conn)? {
                return Err(SupplyJournalBlock::UnattributedCollateral { position: key }.into());
            }
            let open = open_intents(conn)?;
            for entry in &open {
                let untracked_debit = entry.scope.spends(key) && (entry.scope.supply_claim.is_none() || needs_read);
                if untracked_debit || (needs_read && entry.scope.credits(key)) {
                    return Err(SupplyJournalBlock::PendingShareChange {
                        position: key,
                        intent_id: entry.id.clone(),
                    }
                    .into());
                }
            }
            let Some(ceiling) = ceiling.filter(|row| !row.needs_reconciliation) else {
                position.shares = attributable(conn, key, &position.shares)?;
                return Ok(position);
            };
            let shares = Nat::parse(ceiling.shares.as_bytes()).context("decode supply balance ceiling")?;
            let claims = active_claims(&open, key)?;
            let capacity = SupplyCapacity::from_position(key, &position, &shares, &claims)?;
            position.shares = capacity.available_shares().clone();
            Ok(position)
        })
    }

    /// Seeds a ceiling once from a reconciled position with no outstanding mutations.
    #[cfg(test)]
    pub(crate) fn initialize_supply_ceiling(&self, key: SupplyPositionKey, reconciled_shares: &Nat) -> Result<()> {
        self.save_reconciled_supply_ceiling(key, reconciled_shares, false)
    }

    pub(super) fn save_reconciled_supply_ceiling(
        &self,
        key: SupplyPositionKey,
        shares: &Nat,
        refresh: bool,
    ) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            // Keeps the first verified ceiling if another request initialized it during the read.
            if refresh && !needs_reconciliation(conn, key)? {
                return Ok(());
            }
            for entry in open_intents(conn)? {
                if entry.scope.spends(key) || entry.scope.credits(key) {
                    return Err(SupplyJournalBlock::PendingShareChange {
                        position: key,
                        intent_id: entry.id,
                    }
                    .into());
                }
            }
            let shares = attributable(conn, key, shares)?;
            if has_unscoped_holding(conn)? {
                return Err(SupplyJournalBlock::UnattributedCollateral { position: key }.into());
            }
            diesel::sql_query(
                "INSERT INTO liquidation_supply_positions (profile, pool, shares) VALUES (?, ?, ?) \
                 ON CONFLICT(profile, pool) DO UPDATE SET shares = excluded.shares, needs_reconciliation = 0 \
                 WHERE ? AND liquidation_supply_positions.needs_reconciliation = 1",
            )
            .bind::<Text, _>(key.profile.to_text())
            .bind::<Text, _>(key.pool.to_text())
            .bind::<Text, _>(shares.0.to_string())
            .bind::<Bool, _>(refresh)
            .execute(conn)?;
            Ok(())
        })
    }
}

pub(super) fn needs_reconciliation(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<bool> {
    Ok(load_ceiling(conn, key)?.is_none_or(|ceiling| ceiling.needs_reconciliation))
}

fn attributable(conn: &mut SqliteConnection, key: SupplyPositionKey, observed: &Nat) -> Result<Nat> {
    if super::supply_records::manual_change_pending(conn, key)? {
        return Err(SupplyJournalBlock::ManualOperation { position: key }.into());
    }
    let held = earmarked_shares(conn, key)?.ok_or(SupplyJournalBlock::UnattributedCollateral { position: key })?;
    Ok(nat_saturating_sub(observed, &held))
}

fn load_ceiling(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<Option<CeilingRow>> {
    Ok(diesel::sql_query(
        "SELECT shares, needs_reconciliation FROM liquidation_supply_positions WHERE profile = ? AND pool = ?",
    )
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .get_result::<CeilingRow>(conn)
    .optional()?)
}

fn read_ceiling(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<CeilingRow> {
    load_ceiling(conn, key)?.ok_or_else(|| SupplyJournalBlock::Uninitialized { position: key }.into())
}

impl SqliteWalStore {
    /// Seeds a manual withdrawal from the same free balance used for liquidation offers.
    pub(crate) fn withdrawal_capacity(
        &self,
        key: SupplyPositionKey,
        position: &SharePosition,
    ) -> Result<SupplyCapacity> {
        let mut conn = self.get_conn()?;
        if needs_reconciliation(&mut conn, key)? {
            self.save_reconciled_supply_ceiling(key, &position.shares, true)?;
        }
        conn.transaction(|conn| {
            let ceiling = read_ceiling(conn, key)?;
            anyhow::ensure!(!ceiling.needs_reconciliation, "unverified supply balance");
            let shares = Nat::parse(ceiling.shares.as_bytes())?;
            Ok(SupplyCapacity::from_position(
                key,
                position,
                &shares,
                &active_claims(&open_intents(conn)?, key)?,
            )?)
        })
    }
}

/// Posts a withdrawal bound before sending and credits each confirmed deposit sweep once.
pub(super) fn apply_manual_change(
    conn: &mut SqliteConnection,
    saved: &crate::liquidation::supply_service::SupplyOperation,
    operation: &crate::liquidation::supply_service::SupplyOperation,
) -> Result<()> {
    use crate::liquidation::supply_service::SupplyPhase;
    let pool = operation.request.pool;
    let (profile, amount, debit) = match &operation.phase {
        SupplyPhase::Withdrawing { profile, .. } => {
            let position = SupplyPositionKey {
                profile: *profile,
                pool,
            };
            let invalid = || SupplyJournalBlock::InvalidWithdrawalClaim { position };
            let (_, amount) = operation
                .withdrawal_claim
                .as_ref()
                .filter(|(owner, shares)| owner == profile && shares != &0u8)
                .ok_or_else(invalid)?;
            if saved.withdrawal_claim.is_some() {
                anyhow::ensure!(saved.withdrawal_claim == operation.withdrawal_claim, invalid());
                return Ok(());
            }
            (*profile, amount, true)
        }
        SupplyPhase::Rejected { .. } if saved.active() => {
            let Some((profile, amount)) = &saved.withdrawal_claim else {
                return Ok(());
            };
            (*profile, amount, false)
        }
        SupplyPhase::Completed { .. } if saved.active() => {
            let Some((profile, sweep, amount)) = &operation.deposit_credit else {
                return Ok(());
            };
            // Credits a shared sweep only on its first completed deposit.
            let prior = diesel::sql_query(
                "SELECT COUNT(*) AS count FROM supply_operations
                WHERE pool = ? AND active = 0 AND CASE WHEN json_valid(state_json) THEN
                json_extract(state_json,'$.ic_url') = ? AND json_type(state_json,'$.phase.Completed') = 'object'
                AND json_extract(state_json,'$.deposit_credit[1]') = ? END",
            )
            .bind::<Text, _>(pool.to_text())
            .bind::<Text, _>(&operation.ic_url)
            .bind::<diesel::sql_types::BigInt, _>(i64::try_from(*sweep)?)
            .get_result::<MovementCount>(conn)?;
            if prior.count != 0 {
                return Ok(());
            }
            (*profile, amount, false)
        }
        _ => return Ok(()),
    };
    let key = SupplyPositionKey { profile, pool };
    let Some(ceiling) = load_ceiling(conn, key)? else {
        anyhow::ensure!(!debit, "missing supply ceiling");
        return Ok(());
    };
    let shares = Nat::parse(ceiling.shares.as_bytes())?;
    let next = if debit {
        let claimed = active_claims(&open_intents(conn)?, key)?
            .into_iter()
            .fold(Nat::from(0u8), |sum, claim| sum + claim.shares);
        anyhow::ensure!(
            !ceiling.needs_reconciliation && amount.clone() + claimed <= shares,
            "insufficient free shares"
        );
        shares - amount.clone()
    } else {
        shares + amount.clone()
    };
    diesel::sql_query("UPDATE liquidation_supply_positions SET shares = ? WHERE profile = ? AND pool = ?")
        .bind::<Text, _>(next.0.to_string())
        .bind::<Text, _>(profile.to_text())
        .bind::<Text, _>(pool.to_text())
        .execute(conn)?;
    Ok(())
}

#[derive(QueryableByName)]
struct MovementCount {
    #[diesel(sql_type = Integer)]
    count: i32,
}

fn active_claims(open: &[OpenIntent], key: SupplyPositionKey) -> Result<Vec<ShareClaim>> {
    open.iter()
        .filter(|entry| entry.scope.spends(key))
        .filter_map(|entry| entry.scope.supply_claim.as_ref())
        .map(|claim| {
            let shares = Nat::parse(claim.reserved_shares.as_bytes()).context("decode reserved supply shares")?;
            Ok(ShareClaim { position: key, shares })
        })
        .collect()
}

/// Calculates the share limit once inside the transaction that saves the signed request.
pub(super) fn claim_for_offer(
    conn: &mut SqliteConnection,
    open: &[OpenIntent],
    key: SupplyPositionKey,
    position: &SharePosition,
    offered_native: &Nat,
) -> Result<SupplyClaim> {
    let ceiling = read_ceiling(conn, key)?;
    if ceiling.needs_reconciliation {
        return Err(SupplyJournalBlock::UnreconciledDebit { position: key }.into());
    }
    let shares = Nat::parse(ceiling.shares.as_bytes()).context("decode supply balance ceiling")?;
    let claims = active_claims(open, key)?;
    let required = SupplyCapacity::from_position(key, position, &shares, &claims)?.shares_for_offer(offered_native)?;
    Ok(SupplyClaim {
        offered_native: offered_native.0.to_string(),
        reserved_shares: required.0.to_string(),
    })
}

/// Applies the actual burn in the transaction that changes the intent from open to accepted.
pub(super) fn apply_accepted_debit(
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
        // Keeps an untracked legacy burn from leaving a previously seeded ceiling spendable.
        if let Some(key) = funding_position(request) {
            diesel::sql_query(
                "UPDATE liquidation_supply_positions SET needs_reconciliation = 1 WHERE profile = ? AND pool = ?",
            )
            .bind::<Text, _>(key.profile.to_text())
            .bind::<Text, _>(key.pool.to_text())
            .execute(conn)?;
        }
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
    let ceiling = read_ceiling(conn, key)?;
    let shares = Nat::parse(ceiling.shares.as_bytes()).context("decode supply balance ceiling")?;
    let burned = &funding.burned_supply_shares;
    let needs_reconciliation = ceiling.needs_reconciliation || burned > &reserved || burned > &shares;
    if burned > &reserved || burned > &shares {
        tracing::warn!(%intent_id, profile = %key.profile, pool = %key.pool, %burned, %reserved, balance = %shares,
            "Confirmed liquidation burn requires supply position reconciliation");
    }
    let remaining = nat_saturating_sub(&shares, burned);
    diesel::sql_query(
        "UPDATE liquidation_supply_positions SET shares = ?, needs_reconciliation = ? WHERE profile = ? AND pool = ?",
    )
    .bind::<Text, _>(remaining.0.to_string())
    .bind::<Bool, _>(needs_reconciliation)
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .execute(conn)?;
    Ok(())
}

pub(super) fn initialize_schema(conn: &mut SqliteConnection) -> Result<()> {
    // Stores the verified share ceiling as decimal text for each position.
    conn.batch_execute(
        r#"
        CREATE TABLE IF NOT EXISTS liquidation_supply_positions (
            profile TEXT NOT NULL,
            pool TEXT NOT NULL,
            shares TEXT NOT NULL,
            needs_reconciliation INTEGER NOT NULL DEFAULT 0 CHECK (needs_reconciliation IN (0, 1)),
            PRIMARY KEY (profile, pool)
        );
        "#,
    )?;
    Ok(())
}
