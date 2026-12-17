use anyhow::{Context, Result};
use candid::{Nat, Principal};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{Bool, Integer, Nullable, Text},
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
    LiquidationIntentStatus,
    liquidation_intake::open_intents,
    sqlite::SqliteWalStore,
    supply_records::{has_unattributed_collateral, has_unscoped_holding, manual_supply_reserves_pool},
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
    #[error("a manual supply operation owns the pool for supply position {position:?}")]
    ManualOperation { position: SupplyPositionKey },
    #[error("supply position {position:?} has collateral whose share count has not been reconciled")]
    UnattributedCollateral { position: SupplyPositionKey },
    #[error("collateral pool {pool} has a withdrawal in progress")]
    ShareWithdrawal { pool: Principal },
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

#[derive(QueryableByName)]
struct ClaimRow {
    #[diesel(sql_type = Text)]
    profile: String,
    #[diesel(sql_type = Text)]
    pool: String,
    #[diesel(sql_type = Text)]
    offered_native: String,
    #[diesel(sql_type = Text)]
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

pub(super) fn credits_position(request: &ExecutorRequest, key: SupplyPositionKey) -> bool {
    request.liquidation.collateral_share_receiver == Some(key.profile)
        && request.liquidation.collateral_pool_id == key.pool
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
        "EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name IN
            ('liquidation_supply_positions', 'liquidation_supply_ingress', 'liquidation_supply_reservations'))",
    ))
    .get_result(conn)?)
}

impl SqliteWalStore {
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
            check_unattributed_changes(conn, key)?;
            let ceiling = load_ceiling(conn, key)?;
            let needs_read = ceiling.as_ref().is_none_or(|row| row.needs_reconciliation);
            if needs_read && has_unscoped_holding(conn)? {
                return Err(SupplyJournalBlock::UnattributedCollateral { position: key }.into());
            }
            for entry in open_intents(conn, true)? {
                let untracked_debit = funding_position(&entry.request).is_some_and(|other| {
                    other.profile == key.profile && (!entry.has_reservation || (needs_read && other.pool == key.pool))
                });
                if untracked_debit || credits_position(&entry.request, key) {
                    return Err(SupplyJournalBlock::PendingShareChange {
                        position: key,
                        intent_id: entry.id,
                    }
                    .into());
                }
            }
            let Some(ceiling) = ceiling.filter(|row| !row.needs_reconciliation) else {
                return Ok(position);
            };
            let shares = Nat::parse(ceiling.shares.as_bytes()).context("decode supply balance ceiling")?;
            let claims = active_claims(conn, key)?;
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
            for entry in open_intents(conn, true)? {
                if funding_position(&entry.request) == Some(key) || credits_position(&entry.request, key) {
                    return Err(SupplyJournalBlock::PendingShareChange {
                        position: key,
                        intent_id: entry.id,
                    }
                    .into());
                }
            }
            check_unattributed_changes(conn, key)?;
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

fn check_unattributed_changes(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<()> {
    if manual_supply_reserves_pool(conn, key.pool)? {
        return Err(SupplyJournalBlock::ManualOperation { position: key }.into());
    }
    if has_unattributed_collateral(conn, key)? {
        return Err(SupplyJournalBlock::UnattributedCollateral { position: key }.into());
    }
    Ok(())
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

pub(super) fn dirty_ceiling(conn: &mut SqliteConnection, pool: Principal, profile: Option<Principal>) -> Result<()> {
    let profile = profile.map(|id| id.to_text());
    diesel::sql_query(
        "UPDATE liquidation_supply_positions SET needs_reconciliation = 1 WHERE pool = ? AND (? IS NULL OR profile = ?)",
    )
    .bind::<Text, _>(pool.to_text())
    .bind::<Nullable<Text>, _>(profile.as_deref())
    .bind::<Nullable<Text>, _>(profile.as_deref())
    .execute(conn)?;
    Ok(())
}

fn active_claims(conn: &mut SqliteConnection, key: SupplyPositionKey) -> Result<Vec<ShareClaim>> {
    diesel::sql_query(
        "SELECT reservation.profile, reservation.pool, reservation.offered_native, reservation.reserved_shares \
         FROM liquidation_supply_reservations AS reservation JOIN liquidation_intents AS intent USING (intent_id) \
         WHERE reservation.profile = ? AND reservation.pool = ? AND intent.status IN (?, ?)",
    )
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
    .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
    .load::<ClaimRow>(conn)?
    .into_iter()
    .map(|row| {
        let shares = Nat::parse(row.reserved_shares.as_bytes()).context("decode reserved supply shares")?;
        Ok(ShareClaim { position: key, shares })
    })
    .collect()
}

/// Writes the claim in the caller's intake transaction after checking all existing claims for the position.
pub(super) fn insert_claim(
    conn: &mut SqliteConnection,
    intent_id: &str,
    key: SupplyPositionKey,
    position: &SharePosition,
    offered_native: &Nat,
) -> Result<()> {
    check_unattributed_changes(conn, key)?;
    let ceiling = read_ceiling(conn, key)?;
    if ceiling.needs_reconciliation {
        return Err(SupplyJournalBlock::UnreconciledDebit { position: key }.into());
    }
    let shares = Nat::parse(ceiling.shares.as_bytes()).context("decode supply balance ceiling")?;
    let claims = active_claims(conn, key)?;
    let required = SupplyCapacity::from_position(key, position, &shares, &claims)?.shares_for_offer(offered_native)?;
    diesel::sql_query(
        "INSERT INTO liquidation_supply_reservations (intent_id, profile, pool, offered_native, reserved_shares) \
         VALUES (?, ?, ?, ?, ?)",
    )
    .bind::<Text, _>(intent_id)
    .bind::<Text, _>(key.profile.to_text())
    .bind::<Text, _>(key.pool.to_text())
    .bind::<Text, _>(offered_native.0.to_string())
    .bind::<Text, _>(required.0.to_string())
    .execute(conn)?;
    Ok(())
}

/// Applies the actual burn in the transaction that changes the intent from open to accepted.
pub(super) fn apply_accepted_debit(
    conn: &mut SqliteConnection,
    intent_id: &str,
    request: &ExecutorRequest,
    liquidation: &LiquidationResult,
) -> Result<()> {
    let claim = diesel::sql_query(
        "SELECT profile, pool, offered_native, reserved_shares FROM liquidation_supply_reservations WHERE intent_id = ?",
    )
    .bind::<Text, _>(intent_id)
    .get_result::<ClaimRow>(conn)
    .optional()?;
    let Some(claim) = claim else {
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
    if key.profile.to_text() != claim.profile
        || key.pool.to_text() != claim.pool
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
    // Stores arbitrary-precision share counts as decimal text and derives claim status from the intent.
    conn.batch_execute(
        r#"
        CREATE TABLE IF NOT EXISTS liquidation_supply_positions (
            profile TEXT NOT NULL,
            pool TEXT NOT NULL,
            shares TEXT NOT NULL,
            needs_reconciliation INTEGER NOT NULL DEFAULT 0 CHECK (needs_reconciliation IN (0, 1)),
            PRIMARY KEY (profile, pool)
        );
        CREATE TABLE IF NOT EXISTS liquidation_supply_reservations (
            intent_id TEXT PRIMARY KEY NOT NULL REFERENCES liquidation_intents(intent_id),
            profile TEXT NOT NULL,
            pool TEXT NOT NULL,
            offered_native TEXT NOT NULL,
            reserved_shares TEXT NOT NULL,
            FOREIGN KEY (profile, pool) REFERENCES liquidation_supply_positions(profile, pool)
        );
        CREATE INDEX IF NOT EXISTS idx_liquidation_supply_reservations_position
        ON liquidation_supply_reservations (profile, pool);
        "#,
    )?;
    Ok(())
}
