use anyhow::{Context as _, Result};
use async_trait::async_trait;
use candid::Principal;
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    sql_types::{BigInt, Bool, Integer, Nullable, Text},
};
use ic_agent::agent::signed::SignedUpdate;

use crate::{
    accounting::wallet::Wallet,
    executors::executor::ExecutorRequest,
    liquidation::{
        funding_policy::SelectedFunding,
        share_position_adapter::{SharePosition, ledger_of},
        supply_reservations::SupplyPositionKey,
    },
    persistance::{
        LiqMetaWrapper, LiquidationIntentConflict, LiquidationIntentRecord, LiquidationIntentStatus,
        LiquidationIntentStore, ResultStatus, ShareHolding, WalProfitSnapshot, now_secs,
    },
    stages::executor::ExecutionReceipt,
};

use crate::liquidation::collateral_payout_utils::{CollateralPayout, delivery_payout};

use super::{sqlite::SqliteWalStore, supply_reservations};
use liquidium_pipeline_core::types::protocol_types::{LiquidationResult, TransferStatus};

#[path = "liquidation_intake/main_transfers.rs"]
pub(crate) mod main_transfers;

/// Names a payout result that needs reconciliation before collateral can be spent.
pub const SHARE_PROFILE_MISMATCH: &str = "collateral payout does not match the requested lending profile; reconcile the position and transfers before releasing this row";

/// Returns the initial row status from the credited profile and token settlement.
fn first_status(receipt: &ExecutionReceipt, liquidation: &LiquidationResult) -> (ResultStatus, Option<&'static str>) {
    match delivery_payout(&receipt.request, liquidation) {
        Err(_) => (ResultStatus::OperatorRequired, Some(SHARE_PROFILE_MISMATCH)),
        Ok(CollateralPayout::Shares(_)) => (ResultStatus::HeldAsShares, None),
        Ok(CollateralPayout::NoCollateral) => (ResultStatus::Enqueued, None),
        Ok(CollateralPayout::Underlying) if matches!(liquidation.collateral_tx.status, TransferStatus::Success) => {
            (ResultStatus::Enqueued, None)
        }
        Ok(CollateralPayout::Underlying) => (ResultStatus::WaitingCollateral, None),
    }
}

impl SqliteWalStore {
    /// Counts journaled share claims, credits and outcomes for one position.
    pub(crate) fn supply_revision(&self, key: SupplyPositionKey) -> Result<i64> {
        #[derive(QueryableByName)]
        struct Revision {
            #[diesel(sql_type = BigInt)]
            revision: i64,
        }
        let row = diesel::sql_query(
            "SELECT
             (SELECT COUNT(*) FROM withdrawal_attempts WHERE pool = ?1 AND profile = ?2) +
             (SELECT COALESCE(SUM(2 - active), 0) FROM supply_operations WHERE pool = ?1
              AND CASE WHEN json_valid(state_json) THEN COALESCE(json_extract(state_json,'$.withdrawal_claim[0]'),
                           json_extract(state_json,'$.deposit_profile')) = ?2 END) +
             (SELECT COALESCE(SUM(1 + (status IN (?3, ?4))), 0) FROM liquidation_intents
              WHERE CASE WHEN json_valid(scope_json) THEN (json_extract(scope_json,'$.debt_pool') = ?1
                     AND json_extract(scope_json,'$.funding.Supply.profile') = ?2
                     AND json_type(scope_json,'$.supply_claim') = 'object')
                 OR (json_extract(scope_json,'$.collateral_pool') = ?1
                     AND json_extract(scope_json,'$.receiver') = ?2) END) AS revision",
        )
        .bind::<Text, _>(key.pool.to_text())
        .bind::<Text, _>(key.profile.to_text())
        .bind::<Integer, _>(LiquidationIntentStatus::Accepted as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Failed as i32)
        .get_result::<Revision>(&mut self.get_conn()?)?;
        Ok(row.revision)
    }

    pub(crate) fn pending_debts(&self) -> Result<std::collections::HashSet<(Principal, Principal)>> {
        Ok(open_intents(&mut *self.get_conn()?)?
            .into_iter()
            .map(|entry| (entry.scope.borrower, entry.scope.debt_pool))
            .collect())
    }

    /// Records the operator's two evidence references only for a stale wallet call without a receipt.
    pub(crate) fn record_wallet_absence(&self, id: &str, lending: &str, ledger: &str) -> Result<()> {
        self.ensure_writable()?;
        anyhow::ensure!(
            !lending.trim().is_empty() && !ledger.trim().is_empty(),
            "both Lending and ledger evidence are required"
        );
        // Allows time for ingress expiry and clock skew before considering operator evidence.
        const QUIET_SECS: i64 = 15 * 60;
        self.get_conn()?.immediate_transaction(|conn| {
            let now = now_secs();
            let saved = diesel::sql_query(
                "SELECT intent_id, request_json, scope_json FROM liquidation_intents WHERE intent_id = ?",
            )
            .bind::<Text, _>(id)
            .get_result::<OpenRow>(conn)?;
            let request = IntentScope::decode(saved.scope_json.as_deref(), &saved.request_json)?;
            anyhow::ensure!(request.funding == SelectedFunding::Wallet, "expected a wallet intent");
            if let Some(update) = Self::signed_ingress(conn, id, "$.wallet_ingress")? {
                let expiry = i64::try_from(update.ingress_expiry / 1_000_000_000)?;
                anyhow::ensure!(now > expiry.saturating_add(120), "wallet ingress has not expired");
            }
            let changed = diesel::sql_query(
                "UPDATE liquidation_intents SET status = ?, last_error = ?, updated_at = ?
                 WHERE intent_id = ? AND status IN (?, ?) AND updated_at < ?
                   AND liquidation_id IS NULL AND receipt_json IS NULL AND request_json = ?
                   AND CASE WHEN scope_json IS NULL THEN 1 WHEN json_valid(scope_json) THEN
                       json_type(scope_json, '$.supply_ingress') IS NULL AND json_type(scope_json, '$.supply_claim') IS NULL END",
            )
            .bind::<Integer, _>(LiquidationIntentStatus::Failed as i32)
            .bind::<Text, _>(format!("operator verified absence, Lending {lending}, ledger {ledger}"))
            .bind::<BigInt, _>(now)
            .bind::<Text, _>(id)
            .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
            .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
            .bind::<BigInt, _>(now.saturating_sub(QUIET_SECS))
            .bind::<Text, _>(&saved.request_json)
            .execute(conn)?;
            anyhow::ensure!(
                changed == 1,
                "expected an open wallet intent without an acceptance and unchanged for 15 minutes"
            );
            Ok(())
        })
    }

    pub fn set_daemon_paused(&self, paused: bool) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "INSERT INTO daemon_control_state (singleton_id, paused, updated_at) VALUES (1, ?, ?) \
             ON CONFLICT(singleton_id) DO UPDATE SET paused = excluded.paused, updated_at = excluded.updated_at",
        )
        .bind::<Integer, _>(if paused { 1 } else { 0 })
        .bind::<BigInt, _>(now_secs())
        .execute(&mut conn)?;
        Ok(())
    }

    pub fn daemon_paused(&self) -> Result<bool> {
        #[derive(QueryableByName)]
        struct StateRow {
            #[diesel(sql_type = Integer)]
            paused: i32,
        }

        let mut conn = self.get_conn()?;
        let row = diesel::sql_query("SELECT paused FROM daemon_control_state WHERE singleton_id = 1 LIMIT 1")
            .get_result::<StateRow>(&mut conn)
            .optional()?;
        Ok(row.is_some_and(|row| row.paused != 0))
    }
}

#[derive(QueryableByName)]
struct IntentSqlRow {
    #[diesel(sql_type = Text)]
    intent_id: String,
    #[diesel(sql_type = Nullable<Text>)]
    liquidation_id: Option<String>,
    #[diesel(sql_type = Integer)]
    status: i32,
    #[diesel(sql_type = Text)]
    request_json: String,
    #[diesel(sql_type = Nullable<Text>)]
    receipt_json: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    last_error: Option<String>,
    #[diesel(sql_type = BigInt)]
    created_at: i64,
    #[diesel(sql_type = BigInt)]
    updated_at: i64,
}

impl TryFrom<IntentSqlRow> for LiquidationIntentRecord {
    type Error = anyhow::Error;

    fn try_from(row: IntentSqlRow) -> Result<Self> {
        Ok(Self {
            intent_id: row.intent_id,
            liquidation_id: row.liquidation_id,
            status: row.status.try_into()?,
            request_json: row.request_json,
            receipt_json: row.receipt_json,
            last_error: row.last_error,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
}

/// Preserves the affected resources even when recovery cannot decode the whole request.
#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct IntentScope {
    pub funding: SelectedFunding,
    pub borrower: Principal,
    pub debt_pool: Principal,
    pub ledger: Option<Principal>,
    pub debit: candid::Nat,
    pub collateral_pool: Principal,
    pub receiver: Option<Principal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supply_claim: Option<supply_reservations::SupplyClaim>,
}

impl IntentScope {
    pub fn spends(&self, key: SupplyPositionKey) -> bool {
        self.funding == (SelectedFunding::Supply { profile: key.profile }) && self.debt_pool == key.pool
    }

    pub fn credits(&self, key: SupplyPositionKey) -> bool {
        self.receiver == Some(key.profile) && self.collateral_pool == key.pool
    }

    pub fn from_request(request: &ExecutorRequest) -> Self {
        let liquidation = &request.liquidation;
        Self {
            funding: request.funding,
            borrower: liquidation.borrower,
            debt_pool: liquidation.debt_pool_id,
            ledger: ledger_of(&request.debt_asset).ok(),
            debit: liquidation.debt_amount.clone() + request.debt_asset.fee(),
            collateral_pool: liquidation.collateral_pool_id,
            receiver: liquidation.collateral_share_receiver,
            supply_claim: None,
        }
    }

    pub fn decode(scope: Option<&str>, request: &str) -> Result<Self> {
        if let Some(saved) = scope.and_then(|json| serde_json::from_str(json).ok()) {
            return Ok(saved);
        }
        if let Ok(full) = serde_json::from_str(request) {
            return Ok(Self::from_request(&full));
        }
        // Recovers admission fields even when a legacy swap or profit payload is unreadable.
        #[derive(serde::Deserialize)]
        struct Admission {
            #[serde(default)]
            funding: SelectedFunding,
            liquidation: Debt,
            debt_asset: liquidium_pipeline_core::tokens::chain_token::ChainToken,
        }
        #[derive(serde::Deserialize)]
        struct Debt {
            borrower: Principal,
            debt_pool_id: Principal,
            collateral_pool_id: Principal,
            collateral_share_receiver: Option<Principal>,
            debt_amount: candid::Nat,
        }
        let Admission {
            funding,
            liquidation,
            debt_asset,
        } = serde_json::from_str(request)?;
        Ok(Self {
            funding,
            borrower: liquidation.borrower,
            debt_pool: liquidation.debt_pool_id,
            ledger: Some(ledger_of(&debt_asset).map_err(anyhow::Error::msg)?),
            debit: liquidation.debt_amount + debt_asset.fee(),
            collateral_pool: liquidation.collateral_pool_id,
            receiver: liquidation.collateral_share_receiver,
            supply_claim: None,
        })
    }
}

pub(super) struct OpenIntent {
    pub id: String,
    pub scope: IntentScope,
}

#[derive(QueryableByName)]
struct OpenRow {
    #[diesel(sql_type = Text)]
    intent_id: String,
    #[diesel(sql_type = Text)]
    request_json: String,
    #[diesel(sql_type = Nullable<Text>)]
    scope_json: Option<String>,
}

pub(super) fn open_intents(conn: &mut SqliteConnection) -> Result<Vec<OpenIntent>> {
    diesel::sql_query(
        "SELECT intent_id, request_json, scope_json FROM liquidation_intents WHERE status IN (?, ?)",
    )
    .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
    .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
    .load::<OpenRow>(conn)?
    .into_iter()
    .map(|row| {
        let scope = IntentScope::decode(row.scope_json.as_deref(), &row.request_json)
            .with_context(|| format!("decode unresolved liquidation intent {}", row.intent_id))?;
        Ok(OpenIntent {
            id: row.intent_id,
            scope,
        })
    })
    .collect()
}

/// Checks unresolved intents inside the same write transaction that saves the new intent.
fn check_intent_conflicts(
    conn: &mut SqliteConnection,
    request: &ExecutorRequest,
    reservation_position: Option<SupplyPositionKey>,
) -> Result<Vec<OpenIntent>> {
    let open = open_intents(conn)?;
    for saved in &open {
        let previous = &saved.scope;

        // Blocks a second attempt on the same borrower and debt pool across funding modes.
        if previous.borrower == request.liquidation.borrower && previous.debt_pool == request.liquidation.debt_pool_id {
            return Err(LiquidationIntentConflict::Position {
                intent_id: saved.id.clone(),
            }
            .into());
        }

        // Holds further supply debits from the profile if either request lacks an amount reservation.
        if let SelectedFunding::Supply { profile } = request.funding
            && previous.funding == request.funding
            && previous.debt_pool == request.liquidation.debt_pool_id
            && (reservation_position.is_none() || previous.supply_claim.is_none())
        {
            return Err(LiquidationIntentConflict::FundingProfile {
                intent_id: saved.id.clone(),
                profile,
            }
            .into());
        }
    }
    Ok(open)
}

enum Submission<'a> {
    Wallet {
        update: &'a SignedUpdate,
        fee: &'a candid::Nat,
    },
    Supply {
        update: &'a SignedUpdate,
        reservation: Option<(supply_reservations::SupplyClaim, &'a SharePosition)>,
    },
    Legacy,
}

fn insert_submitting(
    conn: &mut SqliteConnection,
    intent_id: &str,
    request: &ExecutorRequest,
    proof: Submission<'_>,
) -> Result<()> {
    #[derive(serde::Serialize)]
    struct Evidence<'a> {
        #[serde(flatten)]
        scope: IntentScope,
        wallet_ingress: Option<&'a SignedUpdate>,
        #[serde(skip_serializing_if = "Option::is_none")]
        supply_ingress: Option<&'a SignedUpdate>,
        supply_before: Option<String>,
    }
    let mut evidence = Evidence {
        scope: IntentScope::from_request(request),
        wallet_ingress: None,
        supply_ingress: None,
        supply_before: None,
    };
    match proof {
        Submission::Wallet { update, fee } => {
            evidence.scope.debit = request.liquidation.debt_amount.clone() + fee.clone();
            evidence.wallet_ingress = Some(update);
        }
        Submission::Supply { update, reservation } => {
            evidence.supply_ingress = Some(update);
            if let Some((claim, position)) = reservation {
                evidence.scope.supply_claim = Some(claim);
                evidence.supply_before = Some(position.shares.0.to_string());
            }
        }
        Submission::Legacy => {}
    }
    let now = now_secs();
    diesel::sql_query(
        "INSERT INTO liquidation_intents \
         (intent_id, status, request_json, scope_json, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind::<Text, _>(intent_id)
    .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
    .bind::<Text, _>(serde_json::to_string(request)?)
    .bind::<Text, _>(serde_json::to_string(&evidence)?)
    .bind::<BigInt, _>(now)
    .bind::<BigInt, _>(now)
    .execute(conn)?;
    Ok(())
}

impl SqliteWalStore {
    fn signed_ingress(conn: &mut SqliteConnection, id: &str, path: &str) -> Result<Option<SignedUpdate>> {
        #[derive(QueryableByName)]
        struct Saved {
            #[diesel(sql_type = Text)]
            ingress: String,
        }
        let row = diesel::sql_query(
            "SELECT json_extract(scope_json, ?) AS ingress FROM liquidation_intents
             WHERE intent_id = ? AND CASE WHEN json_valid(scope_json) THEN json_type(scope_json, ?) = 'object' END",
        )
        .bind::<Text, _>(path)
        .bind::<Text, _>(id)
        .bind::<Text, _>(path)
        .get_result::<Saved>(conn)
        .optional()?;
        row.map(|saved| serde_json::from_str(&saved.ingress).map_err(Into::into))
            .transpose()
    }

    /// Commits the Main debit and its signed request before the first network send.
    pub(crate) fn admit_wallet(
        &self,
        id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
        fee: &candid::Nat,
        funds: &crate::liquidation::funding_policy::WalletFunds,
    ) -> Result<()> {
        self.ensure_writable()?;
        let ledger = ledger_of(&request.debt_asset).map_err(anyhow::Error::msg)?;
        let required = request.liquidation.debt_amount.clone() + fee.clone();
        self.get_conn()?.immediate_transaction(|conn| {
            let open = check_intent_conflicts(conn, request, None)?;
            let current = main_transfers::obligations_with_open(conn, update.sender, ledger, open)?;
            funds.check(Wallet::Main(update.sender), ledger, &current, &required)?;
            insert_submitting(conn, id, request, Submission::Wallet { update, fee })
        })
    }

    /// Saves the amount claim with the exact signed update, or rolls both back.
    pub(crate) fn create_supply_submitting_with_reservation(
        &self,
        intent_id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
        position: &SharePosition,
        before: &supply_reservations::SupplyCheckpoint,
    ) -> Result<()> {
        let key = supply_reservations::validate_request(request, update)?;
        self.save_supply_submitting(intent_id, request, update, Some((key, position, before)))
    }

    fn save_supply_submitting(
        &self,
        intent_id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
        reservation: Option<(
            SupplyPositionKey,
            &SharePosition,
            &supply_reservations::SupplyCheckpoint,
        )>,
    ) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        conn.immediate_transaction(|conn| {
            let open = check_intent_conflicts(conn, request, reservation.map(|(key, ..)| key))?;
            let reservation = match reservation {
                Some((key, position, before)) => {
                    let claim = supply_reservations::claim_for_offer(
                        conn,
                        &open,
                        key,
                        position,
                        &request.liquidation.debt_amount,
                        before,
                    )?;
                    Some((claim, position))
                }
                None => None,
            };
            insert_submitting(conn, intent_id, request, Submission::Supply { update, reservation })
        })
    }
}

#[async_trait]
impl LiquidationIntentStore for SqliteWalStore {
    async fn main_approval_allowed(&self, ledger: candid::Principal) -> Result<bool> {
        let mut conn = self.get_conn()?;
        Ok(!main_transfers::main_withdrawal_pending(&mut conn, ledger)?)
    }

    async fn supply_checkpoint(&self, key: SupplyPositionKey) -> Result<supply_reservations::SupplyCheckpoint> {
        self.position_checkpoint(key)
    }

    async fn create_submitting(&self, intent_id: &str, request: &ExecutorRequest) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        conn.immediate_transaction(|conn| {
            check_intent_conflicts(conn, request, None)?;
            if request.funding == SelectedFunding::Wallet
                && let Ok(ledger) = ledger_of(&request.debt_asset)
            {
                if main_transfers::main_withdrawal_pending(conn, ledger)? {
                    return Err(main_transfers::WalletHold::Withdrawal(ledger).into());
                }
            }
            insert_submitting(conn, intent_id, request, Submission::Legacy)
        })
    }

    #[cfg(test)]
    async fn create_supply_submitting(
        &self,
        intent_id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
    ) -> Result<()> {
        self.save_supply_submitting(intent_id, request, update, None)
    }

    async fn create_reserved_supply_submitting(
        &self,
        intent_id: &str,
        request: &ExecutorRequest,
        update: &SignedUpdate,
        position: &SharePosition,
        before: &supply_reservations::SupplyCheckpoint,
    ) -> Result<()> {
        self.create_supply_submitting_with_reservation(intent_id, request, update, position, before)
    }

    async fn wallet_ingress(&self, id: &str) -> Result<Option<SignedUpdate>> {
        Self::signed_ingress(&mut *self.get_conn()?, id, "$.wallet_ingress")
    }

    /// Identifies the pre-call balance and every later claim or movement for this position.
    async fn supply_read_checkpoint(&self, intent_id: &str) -> Result<Option<(candid::Nat, i64)>> {
        #[derive(QueryableByName)]
        struct Baseline {
            #[diesel(sql_type = Text)]
            observed: String,
            #[diesel(sql_type = Text)]
            profile: String,
            #[diesel(sql_type = Text)]
            pool: String,
        }
        let row = diesel::sql_query(
            "SELECT json_extract(scope_json,'$.supply_before') AS observed,
                    json_extract(scope_json,'$.debt_pool') AS pool,
                    json_extract(scope_json,'$.funding.Supply.profile') AS profile
             FROM liquidation_intents WHERE intent_id = ?
             AND CASE WHEN json_valid(scope_json) THEN json_type(scope_json,'$.supply_before') = 'text'
             AND json_type(scope_json,'$.supply_claim') = 'object' END",
        )
        .bind::<Text, _>(intent_id)
        .get_result::<Baseline>(&mut self.get_conn()?)
        .optional()?;
        row.map(|row| {
            let key = SupplyPositionKey {
                pool: Principal::from_text(row.pool)?,
                profile: Principal::from_text(row.profile)?,
            };
            Ok((candid::Nat::parse(row.observed.as_bytes())?, self.supply_revision(key)?))
        })
        .transpose()
    }

    async fn get_supply_ingress(&self, intent_id: &str) -> Result<Option<SignedUpdate>> {
        Self::signed_ingress(&mut *self.get_conn()?, intent_id, "$.supply_ingress")
    }

    async fn mark_accepted(&self, intent_id: &str, liquidation_id: &str, receipt: &ExecutionReceipt) -> Result<()> {
        self.ensure_writable()?;
        let liquidation = receipt.liquidation_result.as_ref().context("accepted receipt has no liquidation result")?;
        anyhow::ensure!(liquidation.id.to_string() == liquidation_id, "accepted receipt liquidation id mismatch");
        let now = now_secs();
        let share_holding = liquidation.collateral_share_receiver.map(|profile| {
            ShareHolding::new(
                profile,
                receipt.request.liquidation.collateral_pool_id,
                liquidation.amounts.share_payout_native(),
                now,
            )
        });
        let (status, note) = first_status(receipt, liquidation);
        let last_error = note.map(str::to_string);
        let receipt_json = serde_json::to_string(receipt).context("encode accepted liquidation receipt")?;
        let meta_json = serde_json::to_string(&LiqMetaWrapper {
            share_holding,
            profit_snapshot: Some(WalProfitSnapshot {
                expected_profit_raw: receipt.request.expected_profit.to_string(),
                realized_profit_raw: None,
                estimated_profit_raw: None,
                debt_symbol: receipt.request.debt_asset.symbol().to_string(),
                debt_decimals: receipt.request.debt_asset.decimals(),
                updated_at: now,
            }),
            ..LiqMetaWrapper::new(receipt.clone())
        })?;
        let mut conn = self.get_conn()?;
        // Acceptance and runnable work commit together. No importer/cursor can
        // lose the handoff, and a duplicate receipt must never overwrite execution.
        conn.transaction::<_, anyhow::Error, _>(|conn| {
            let updated = diesel::sql_query(
                "UPDATE liquidation_intents SET liquidation_id = ?, status = ?, receipt_json = ?, \
             last_error = NULL, updated_at = ? WHERE intent_id = ? AND status IN (?, ?) \
             AND (liquidation_id IS NULL OR liquidation_id = ?)",
            )
            .bind::<Text, _>(liquidation_id)
            .bind::<Integer, _>(LiquidationIntentStatus::Accepted as i32)
            .bind::<Text, _>(&receipt_json)
            .bind::<BigInt, _>(now)
            .bind::<Text, _>(intent_id)
            .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
            .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
            .bind::<Text, _>(liquidation_id)
            .execute(conn)?;
            if updated != 1 {
                anyhow::bail!("intent {intent_id} is missing or already closed");
            }
            supply_reservations::validate_accepted_debit(conn, intent_id, &receipt.request, liquidation)?;
            diesel::sql_query(
                "INSERT INTO liquidation_results (liq_id, status, created_at, updated_at, meta_json, last_error) \
                 SELECT ?, ?, created_at, ?, ?, ? FROM liquidation_intents WHERE intent_id = ?",
            )
                .bind::<Text, _>(liquidation_id)
                .bind::<Integer, _>(status as i32)
                .bind::<BigInt, _>(now)
                .bind::<Text, _>(&meta_json)
                .bind::<Nullable<Text>, _>(&last_error)
                .bind::<Text, _>(intent_id)
                .execute(conn)?;
            let scope = liquidation
                .collateral_share_receiver
                .or(receipt.request.liquidation.collateral_share_receiver)
                .map_or(super::supply_records::HoldingScope::NoShares, |profile| {
                    super::supply_records::HoldingScope::Shares {
                        pool: receipt.request.liquidation.collateral_pool_id,
                        profile,
                    }
                });
            super::supply_records::record_holding_scope(conn, liquidation_id, scope, None)?;
            Ok(())
        })
    }

    async fn mark_failed(
        &self,
        intent_id: &str,
        liquidation_id: Option<String>,
        receipt: Option<ExecutionReceipt>,
        error: &str,
    ) -> Result<()> {
        self.ensure_writable()?;
        if let Some(result) = receipt.as_ref().and_then(|saved| saved.liquidation_result.as_ref()) {
            anyhow::ensure!(
                liquidation_id.as_ref() == Some(&result.id.to_string()),
                "failed receipt liquidation id mismatch"
            );
        }
        let receipt_json = receipt
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .context("encode failed liquidation receipt")?;
        let no_acceptance = liquidation_id.is_none() && receipt_json.is_none();
        let mut conn = self.get_conn()?;
        conn.immediate_transaction(|conn| {
        let updated = diesel::sql_query(
            "UPDATE liquidation_intents SET liquidation_id = ?, status = ?, receipt_json = ?, \
             last_error = ?, updated_at = ? WHERE intent_id = ? AND status IN (?, ?) \
             AND (liquidation_id IS NULL OR liquidation_id = ?)
             AND CASE WHEN scope_json IS NOT NULL AND json_valid(scope_json) IS NOT 1 THEN 0
                      WHEN scope_json IS NULL AND json_valid(request_json) IS NOT 1 THEN 0
                      WHEN scope_json IS NULL AND json_type(request_json, '$.funding') IS NOT NULL
                           AND json_extract(request_json, '$.funding') IS NOT 'Wallet' THEN 0
                      WHEN ? THEN liquidation_id IS NULL AND receipt_json IS NULL
                      ELSE json_type(scope_json, '$.supply_claim') IS NULL END",
            )
            .bind::<Nullable<Text>, _>(liquidation_id.as_deref())
            .bind::<Integer, _>(LiquidationIntentStatus::Failed as i32)
            .bind::<Nullable<Text>, _>(receipt_json)
            .bind::<Text, _>(error)
            .bind::<BigInt, _>(now_secs())
            .bind::<Text, _>(intent_id)
            .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
            .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
            .bind::<Nullable<Text>, _>(liquidation_id.as_deref())
            .bind::<Bool, _>(no_acceptance)
            .execute(conn)?;
            if updated != 1 {
                anyhow::bail!("intent {intent_id} is missing or already closed");
            }
            Ok(())
        })
    }

    async fn record_supply_intent_absent(&self, intent_id: &str, evidence: &str) -> Result<()> {
        self.ensure_writable()?;
        anyhow::ensure!(
            !evidence.trim().is_empty(),
            "verified absence requires Lending evidence"
        );
        let updated = diesel::sql_query(
            "UPDATE liquidation_intents SET status = ?, last_error = ?, updated_at = ?
             WHERE intent_id = ? AND status IN (?, ?) AND liquidation_id IS NULL AND receipt_json IS NULL
             AND CASE WHEN json_valid(scope_json) THEN json_type(scope_json, '$.supply_ingress') = 'object' END",
        )
        .bind::<Integer, _>(LiquidationIntentStatus::Failed as i32)
        .bind::<Text, _>(format!("operator verified absence: {evidence}"))
        .bind::<BigInt, _>(now_secs())
        .bind::<Text, _>(intent_id)
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .execute(&mut self.get_conn()?)?;
        anyhow::ensure!(updated == 1, "supply intent is closed or has a saved acceptance");
        Ok(())
    }

    async fn mark_ambiguous(&self, intent_id: &str, error: &str, receipt: Option<ExecutionReceipt>) -> Result<()> {
        self.ensure_writable()?;
        let liquidation_id = receipt.as_ref().and_then(|receipt| {
            receipt.liquidation_result.as_ref().map(|liquidation| liquidation.id.to_string())
        });
        let receipt_json = receipt.as_ref().map(serde_json::to_string).transpose()?;
        let mut conn = self.get_conn()?;
        // Keeps a recovered receipt on an ambiguous intent only if it agrees with any saved liquidation ID.
        let updated = diesel::sql_query(
            "UPDATE liquidation_intents SET liquidation_id = ?, receipt_json = ?, status = ?, last_error = ?, updated_at = ? \
             WHERE intent_id = ? AND (status = ? OR (status = ? AND ? IS NOT NULL \
             AND (liquidation_id IS NULL OR liquidation_id = ?)))",
        )
        .bind::<Nullable<Text>, _>(liquidation_id.as_deref())
        .bind::<Nullable<Text>, _>(receipt_json)
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .bind::<Text, _>(error)
        .bind::<BigInt, _>(now_secs())
        .bind::<Text, _>(intent_id)
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .bind::<Nullable<Text>, _>(liquidation_id.as_deref())
        .bind::<Nullable<Text>, _>(liquidation_id.as_deref())
        .execute(&mut conn)?;
        if updated != 1 {
            anyhow::bail!("intent {intent_id} cannot be marked ambiguous with this receipt");
        }
        Ok(())
    }

    async fn recover_submitting_as_ambiguous(&self, reason: &str) -> Result<usize> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        let updated = diesel::sql_query(
            "UPDATE liquidation_intents SET status = ?, last_error = ?, updated_at = ? WHERE status = ?",
        )
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .bind::<Text, _>(reason)
        .bind::<BigInt, _>(now_secs())
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .execute(&mut conn)?;
        Ok(updated)
    }

    async fn list_ambiguous(&self) -> Result<Vec<LiquidationIntentRecord>> {
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "SELECT intent_id, liquidation_id, status, request_json, receipt_json, last_error, \
             created_at, updated_at FROM liquidation_intents WHERE status = ? OR
             (status = ? AND updated_at < ? AND CASE WHEN json_valid(scope_json)
                 THEN json_type(scope_json, '$.supply_ingress') IS NOT 'object' ELSE 0 END)
             ORDER BY created_at ASC",
        )
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .bind::<BigInt, _>(now_secs() - 300)
        .load::<IntentSqlRow>(&mut conn)?
        .into_iter()
        .map(TryInto::try_into)
        .collect()
    }

    async fn list_ambiguous_supply(&self) -> Result<Vec<LiquidationIntentRecord>> {
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "SELECT intent_id, liquidation_id, status, request_json, receipt_json, last_error, \
             created_at, updated_at FROM liquidation_intents \
             WHERE CASE WHEN json_valid(scope_json) THEN json_type(scope_json, '$.supply_ingress') = 'object' END
             AND (status = ? OR (status = ? AND updated_at < ?)) ORDER BY created_at ASC",
        )
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .bind::<BigInt, _>(now_secs() - 300)
        .load::<IntentSqlRow>(&mut conn)?
        .into_iter()
        .map(TryInto::try_into)
        .collect()
    }

    async fn get_intent(&self, intent_id: &str) -> Result<Option<LiquidationIntentRecord>> {
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "SELECT intent_id, liquidation_id, status, request_json, receipt_json, last_error, \
             created_at, updated_at FROM liquidation_intents WHERE intent_id = ? AND status IN (?, ?, ?, ?) LIMIT 1",
        )
        .bind::<Text, _>(intent_id)
        .bind::<Integer, _>(LiquidationIntentStatus::Submitting as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Accepted as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Failed as i32)
        .bind::<Integer, _>(LiquidationIntentStatus::Ambiguous as i32)
        .get_result::<IntentSqlRow>(&mut conn)
        .optional()?
        .map(TryInto::try_into)
        .transpose()
    }

    async fn intent_for_liquidation(&self, liquidation_id: &str) -> Result<Option<LiquidationIntentRecord>> {
        let mut conn = self.get_conn()?;
        diesel::sql_query(
            "SELECT intent_id, liquidation_id, status, request_json, receipt_json, last_error, \
             created_at, updated_at FROM liquidation_intents WHERE liquidation_id = ? LIMIT 1",
        )
        .bind::<Text, _>(liquidation_id)
        .get_result::<IntentSqlRow>(&mut conn)
        .optional()?
        .map(TryInto::try_into)
        .transpose()
    }
}

pub(super) fn initialize_schema(conn: &mut SqliteConnection) -> Result<()> {
    conn.batch_execute(
        r#"
        CREATE TABLE IF NOT EXISTS liquidation_intents (
            intent_id TEXT PRIMARY KEY NOT NULL,
            liquidation_id TEXT UNIQUE,
            status INTEGER NOT NULL,
            request_json TEXT NOT NULL,
            scope_json TEXT,
            receipt_json TEXT,
            last_error TEXT,
            created_at BIGINT NOT NULL,
            updated_at BIGINT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_liquidation_intents_status ON liquidation_intents(status);

        CREATE TABLE IF NOT EXISTS daemon_control_state (
            singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
            paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
            updated_at BIGINT NOT NULL
        );
        INSERT OR IGNORE INTO daemon_control_state (singleton_id, paused, updated_at)
        VALUES (1, 0, CAST(strftime('%s','now') AS INTEGER));
        "#,
    )?;
    #[derive(QueryableByName)]
    struct Column {
        #[diesel(sql_type = Bool)]
        present: bool,
    }
    let schema = diesel::sql_query(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('liquidation_intents') WHERE name='scope_json') AS present",
    )
    .get_result::<Column>(conn)?;
    if !schema.present {
        conn.batch_execute("ALTER TABLE liquidation_intents ADD COLUMN scope_json TEXT")?;
    }
    conn.batch_execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_supply_request_id
         ON liquidation_intents(json_extract(scope_json, '$.supply_ingress.request_id'))
         WHERE CASE WHEN json_valid(scope_json) THEN json_type(scope_json, '$.supply_ingress') = 'object' END;",
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "liquidation_intake/tests/supply_reservations.rs"]
mod reservation_tests;

#[cfg(test)]
pub(in crate::persistance) mod tests {
    use candid::{Nat, Principal};
    use liquidium_pipeline_core::{
        tokens::chain_token::ChainToken,
        types::protocol_types::{
            AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, TransferStatus,
            TxStatus,
        },
    };

    use crate::{
        executors::executor::ExecutorRequest,
        persistance::{LiquidationIntentStatus, LiquidationIntentStore, ResultStatus, WalStore},
        stages::executor::{ExecutionReceipt, ExecutionStatus},
    };

    use super::SqliteWalStore;

    fn principal(text: &str) -> Principal {
        Principal::from_text(text).expect("valid principal")
    }

    pub(super) fn request() -> ExecutorRequest {
        let token = ChainToken::Icp {
            ledger: principal("ryjl3-tyaaa-aaaaa-aaaba-cai"),
            symbol: "ICP".to_string(),
            decimals: 8,
            fee: Nat::from(10_000u64),
        };
        ExecutorRequest {
            funding: Default::default(),
            liquidation: LiquidationRequest {
                borrower: principal("2vxsx-fae"),
                debt_pool_id: principal("hkmli-faaaa-aaaar-qb4ba-cai"),
                collateral_pool_id: principal("hnnn4-iyaaa-aaaar-qb4bq-cai"),
                debt_amount: Nat::from(100_000u64),
                receiver_address: principal("2vxsx-fae"),
                buy_bad_debt: false,
                collateral_share_receiver: None,
            },
            swap_args: None,
            debt_asset: token.clone(),
            collateral_asset: token,
            expected_profit: 10,
            ref_price: Nat::from(1u8),
            debt_ref_price: Nat::from(1u8),
            ref_price_at: 1,
            debt_approval_needed: false,
            min_collateral_amount: Nat::from(90_000u64),
        }
    }

    pub(in crate::persistance) fn receipt(id: u128) -> ExecutionReceipt {
        ExecutionReceipt {
            request: request(),
            liquidation_result: Some(LiquidationResult {
                supply_funding: None,
                amounts: LiquidationAmounts {
                    collateral_received: Nat::from(100_000u64),
                    debt_repaid: Nat::from(90_000u64),
                    collateral_received_as_shares_native: None,
                },
                collateral_asset: AssetType::Unknown,
                debt_asset: AssetType::Unknown,
                status: LiquidationStatus::Success,
                timestamp: 1,
                change_tx: TxStatus {
                    tx_id: None,
                    status: TransferStatus::Success,
                },
                collateral_tx: TxStatus {
                    tx_id: None,
                    status: TransferStatus::Success,
                },
                id,
                collateral_share_receiver: None,
            }),
            status: ExecutionStatus::Success,
            change_received: true,
        }
    }

    fn swap_request() -> crate::swappers::model::SwapRequest {
        let token = request().collateral_asset;
        crate::swappers::model::SwapRequest {
            pay_asset: token.asset_id(),
            pay_amount: liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount::from_raw(
                token.clone(),
                Nat::from(100_000u64),
            ),
            receive_asset: token.asset_id(),
            receive_address: None,
            max_slippage_bps: None,
            venue_hint: None,
        }
    }

    async fn accepted_row(receipt: ExecutionReceipt) -> crate::persistance::LiqResultRecord {
        let temp = tempfile::NamedTempFile::new().expect("temporary database");
        let store = SqliteWalStore::new(temp.path().to_str().expect("database path")).expect("store");
        store.create_submitting("intent-1", &receipt.request).await.unwrap();
        store.mark_accepted("intent-1", "42", &receipt).await.unwrap();
        store.get_result("42").await.unwrap().unwrap()
    }

    #[tokio::test]
    async fn a_cancelled_wallet_submission_reaches_recovery_without_restart() {
        use diesel::RunQueryDsl;

        let temp = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(temp.path().to_str().unwrap()).unwrap();
        store.create_submitting("cancelled", &request()).await.unwrap();
        assert!(store.list_ambiguous().await.unwrap().is_empty());
        diesel::sql_query("UPDATE liquidation_intents SET updated_at = 0")
            .execute(&mut store.get_conn().unwrap())
            .unwrap();
        let entries = store.list_ambiguous().await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].intent_id, "cancelled");
        assert!(store.list_ambiguous_supply().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_wallet_recovery_accepts_missing_scope_but_preserves_unverified_claims() {
        use diesel::connection::SimpleConnection;
        let temp = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(temp.path().to_str().unwrap()).unwrap();
        store.create_submitting("old", &request()).await.unwrap();
        let mut conn = store.get_conn().unwrap();
        conn.batch_execute("UPDATE liquidation_intents SET scope_json = '{'")
            .unwrap();
        assert!(store.mark_failed("old", None, None, "refused").await.is_err());
        conn.batch_execute(
            "UPDATE liquidation_intents SET scope_json = NULL,
             request_json = json_set(request_json, '$.funding', json_object('Supply', json_object()))",
        )
        .unwrap();
        assert!(store.mark_failed("old", None, None, "refused").await.is_err());
        conn.batch_execute(
            "UPDATE liquidation_intents SET request_json = json_remove(request_json, '$.funding'),
             liquidation_id = '42', status = 3",
        )
        .unwrap();
        drop(conn);
        assert!(store.mark_failed("old", None, None, "missing").await.is_err());
        let mut failed = receipt(42);
        failed.liquidation_result.as_mut().unwrap().status = LiquidationStatus::FailedLiquidation("refused".into());
        store
            .mark_failed("old", Some("42".into()), Some(failed), "failed on Lending")
            .await
            .unwrap();
        assert!(store.pending_debts().unwrap().is_empty());
        store.create_submitting("next", &request()).await.unwrap();
    }

    #[tokio::test]
    async fn pending_debts_use_saved_scope_and_read_released_wallet_requests() {
        use diesel::connection::SimpleConnection;
        let temp = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(temp.path().to_str().unwrap()).unwrap();
        let offer = request();
        let debt = (offer.liquidation.borrower, offer.liquidation.debt_pool_id);
        store.create_submitting("old", &offer).await.unwrap();
        store.get_conn().unwrap().batch_execute(
            "UPDATE liquidation_intents SET scope_json = NULL, request_json = json_set(json_remove(request_json, '$.funding'), '$.swap_args', 42)"
        ).unwrap();
        assert!(store.pending_debts().unwrap().contains(&debt));
        let mut other = offer.clone();
        other.liquidation.borrower = Principal::self_authenticating(b"other");
        store.create_submitting("new", &other).await.unwrap();
        store
            .get_conn()
            .unwrap()
            .batch_execute("UPDATE liquidation_intents SET request_json = '{}' WHERE intent_id = 'new'")
            .unwrap();
        assert_eq!(store.pending_debts().unwrap().len(), 2);
        assert!(store.create_submitting("duplicate", &other).await.is_err());
        other.liquidation.borrower = Principal::self_authenticating(b"unrelated");
        store.create_submitting("different", &other).await.unwrap();
        store
            .get_conn()
            .unwrap()
            .batch_execute("UPDATE liquidation_intents SET updated_at = 0")
            .unwrap();
        for id in ["old", "new"] {
            store.record_wallet_absence(id, "events 1-30", "blocks 4-28").unwrap();
        }
        assert_eq!(store.pending_debts().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn competing_wallet_absence_decisions_need_only_one_connection_each() {
        use diesel::RunQueryDsl;
        let temp = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(temp.path().to_str().unwrap()).unwrap();
        store.create_submitting("lost", &request()).await.unwrap();
        store.mark_ambiguous("lost", "timeout", None).await.unwrap();
        let mut reader = store.get_conn().unwrap();
        diesel::sql_query("UPDATE liquidation_intents SET updated_at = 0")
            .execute(&mut reader)
            .unwrap();
        let barrier = std::sync::Barrier::new(2);
        let decide = || {
            barrier.wait();
            store.record_wallet_absence("lost", "events", "blocks")
        };
        std::thread::scope(|scope| {
            let competing = scope.spawn(decide);
            let current = decide();
            assert_ne!(current.is_ok(), competing.join().unwrap().is_ok());
        });
        drop(reader);
        assert_eq!(
            store.get_intent("lost").await.unwrap().unwrap().status,
            LiquidationIntentStatus::Failed
        );
    }

    #[tokio::test]
    async fn verified_wallet_absence_releases_only_an_old_unanswered_offer() {
        use diesel::RunQueryDsl;

        let temp = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(temp.path().to_str().unwrap()).unwrap();
        let mut offer = request();
        offer.liquidation.collateral_share_receiver = Some(principal("2vxsx-fae"));
        offer.liquidation.borrower = Principal::self_authenticating(b"absent");
        let debt = (offer.liquidation.borrower, offer.liquidation.debt_pool_id);
        store.create_submitting("lost", &offer).await.unwrap();
        store.mark_ambiguous("lost", "timeout", None).await.unwrap();
        assert!(store.pending_debts().unwrap().contains(&debt));
        let reconcile = |id| store.record_wallet_absence(id, "events 1-30", "blocks 4-28");
        assert!(reconcile("lost").is_err());
        store.create_submitting("saved", &request()).await.unwrap();
        store.mark_ambiguous("saved", "write failed", Some(receipt(42))).await.unwrap();
        diesel::sql_query("UPDATE liquidation_intents SET updated_at = 0")
            .execute(&mut store.get_conn().unwrap())
            .unwrap();
        assert!(reconcile("saved").is_err());
        assert!(store.record_wallet_absence("lost", "", "blocks").is_err());
        assert!(store.record_wallet_absence("lost", "events", " ").is_err());
        let owner = offer.liquidation.receiver_address;
        let ledger = crate::liquidation::share_position_adapter::ledger_of(&offer.debt_asset).unwrap();
        let available = || {
            crate::liquidation::funding_policy::WalletFunds::preview(&store, owner, ledger, 300_000u64.into())
                .unwrap()
                .available()
        };
        assert_eq!(available(), 80_000u64);
        reconcile("lost").unwrap();
        assert_eq!(available(), 190_000u64);
        assert!(reconcile("lost").is_err());
        assert!(!store.pending_debts().unwrap().contains(&debt));
        let saved = store.get_intent("lost").await.unwrap().unwrap();
        assert_eq!(saved.status, LiquidationIntentStatus::Failed);
        let evidence = saved.last_error.unwrap();
        assert!(evidence.contains("events 1-30") && evidence.contains("blocks 4-28"));
    }

    #[tokio::test]
    async fn accepted_intent_creates_one_execution_without_overwriting_it() {
        let temp = tempfile::NamedTempFile::new().expect("temporary database");
        let path = temp.path().to_str().expect("database path");
        let store = SqliteWalStore::new(path).expect("store");

        store
            .create_submitting("intent-1", &request())
            .await
            .expect("create intent");
        store
            .mark_accepted("intent-1", "42", &receipt(42))
            .await
            .expect("accept intent");

        let intent = store
            .get_intent("intent-1")
            .await
            .expect("read intent")
            .expect("stored intent");
        assert_eq!(intent.status, LiquidationIntentStatus::Accepted);
        assert_eq!(intent.liquidation_id.as_deref(), Some("42"));

        let mut row = store.get_result("42").await.unwrap().unwrap();
        // No swap, but the finalize stage still records the outcome (audit L03).
        assert_eq!(row.status, ResultStatus::Enqueued);
        row.status = ResultStatus::InFlight;
        row.attempt = 3;
        row.meta_json = "checkpoint".into();
        store.upsert_result(row).await.unwrap();
        assert!(store.mark_accepted("intent-1", "42", &receipt(42)).await.is_err());
        let row = store.get_result("42").await.unwrap().unwrap();
        assert_eq!(row.meta_json, "checkpoint");
        assert_eq!(row.attempt, 3);

        // A conflicting execution insert rolls the acceptance update back too.
        store.create_submitting("intent-2", &request()).await.unwrap();
        assert!(store.mark_accepted("intent-2", "42", &receipt(42)).await.is_err());
        assert_eq!(store.get_intent("intent-2").await.unwrap().unwrap().status, LiquidationIntentStatus::Submitting);
    }

    /// One row for each case of each rule of `first_status`.
    #[test]
    fn first_status_follows_its_rules_in_order() {
        struct Case {
            name: &'static str,
            asked_for_shares: bool,
            share_receiver: bool,
            collateral_received: u64,
            swap: bool,
            transfer: TransferStatus,
            status: ResultStatus,
            note: bool,
        }
        let pending = || TransferStatus::Pending;
        let done = || TransferStatus::Success;
        #[rustfmt::skip]
        let cases = [
            Case { name: "rule 1: share payout with a swap", asked_for_shares: true, share_receiver: true, collateral_received: 100_000, swap: true, transfer: done(), status: ResultStatus::HeldAsShares, note: false },
            Case { name: "rule 1: share payout without a swap", asked_for_shares: true, share_receiver: true, collateral_received: 100_000, swap: false, transfer: done(), status: ResultStatus::HeldAsShares, note: false },
            Case { name: "rule 2: missing credited profile, swap follows", asked_for_shares: true, share_receiver: false, collateral_received: 100_000, swap: true, transfer: done(), status: ResultStatus::OperatorRequired, note: true },
            Case { name: "rule 2: missing credited profile, transfer not done", asked_for_shares: true, share_receiver: false, collateral_received: 100_000, swap: true, transfer: pending(), status: ResultStatus::OperatorRequired, note: true },
            Case { name: "missing credited profile without swap", asked_for_shares: true, share_receiver: false, collateral_received: 100_000, swap: false, transfer: done(), status: ResultStatus::OperatorRequired, note: true },
            Case { name: "rule 3: missing credited profile, no collateral", asked_for_shares: true, share_receiver: false, collateral_received: 0, swap: true, transfer: done(), status: ResultStatus::Enqueued, note: false },
            Case { name: "rule 3: token payout done", asked_for_shares: false, share_receiver: false, collateral_received: 100_000, swap: true, transfer: done(), status: ResultStatus::Enqueued, note: false },
            Case { name: "rule 4: token payout not done", asked_for_shares: false, share_receiver: false, collateral_received: 100_000, swap: true, transfer: pending(), status: ResultStatus::WaitingCollateral, note: false },
            Case { name: "rule 4: token payout failed", asked_for_shares: false, share_receiver: false, collateral_received: 100_000, swap: true, transfer: TransferStatus::Failed("x".to_string()), status: ResultStatus::WaitingCollateral, note: false },
        ];
        for case in cases {
            let mut receipt = receipt(42);
            receipt.request.liquidation.collateral_share_receiver =
                case.asked_for_shares.then_some(Principal::anonymous());
            receipt.request.swap_args = case.swap.then(swap_request);
            let liquidation = receipt.liquidation_result.as_mut().unwrap();
            liquidation.collateral_share_receiver = case.share_receiver.then(|| principal("2vxsx-fae"));
            liquidation.amounts.collateral_received = Nat::from(case.collateral_received);
            liquidation.collateral_tx.status = case.transfer;
            let liquidation = receipt.liquidation_result.clone().unwrap();

            let (status, note) = super::first_status(&receipt, &liquidation);
            assert_eq!(status, case.status, "{}", case.name);
            assert_eq!(note.is_some(), case.note, "{}", case.name);
        }
    }

    #[test]
    fn only_unambiguous_token_fallbacks_can_enter_recovery() {
        let mut receipt = receipt(42);
        receipt.request.liquidation.collateral_share_receiver = Some(Principal::anonymous());
        receipt.request.swap_args = Some(swap_request());
        let ChainToken::Icp { ledger, .. } = &receipt.request.collateral_asset else {
            unreachable!()
        };
        let mut result = receipt.liquidation_result.clone().unwrap();
        result.collateral_asset = AssetType::CkAsset(*ledger);
        result.collateral_tx.status = TransferStatus::Pending;
        assert_eq!(
            super::first_status(&receipt, &result).0,
            ResultStatus::WaitingCollateral
        );
        result.collateral_tx.status = TransferStatus::Success;
        assert_eq!(super::first_status(&receipt, &result).0, ResultStatus::Enqueued);
        result.amounts.collateral_received_as_shares_native = Some(1u8.into());
        assert_eq!(super::first_status(&receipt, &result).0, ResultStatus::OperatorRequired);
        result.amounts.collateral_received_as_shares_native = None;
        receipt.request.swap_args = None;
        assert_eq!(super::first_status(&receipt, &result).0, ResultStatus::OperatorRequired);
    }

    /// A share payout has `collateral_tx = Success` and no tokens. Thus the row must not go to the swap.
    #[tokio::test]
    async fn a_share_payout_starts_as_a_held_row_with_its_position() {
        let profile = principal("hnnn4-iyaaa-aaaar-qb4bq-cai");
        let mut receipt = receipt(42);
        receipt.request.liquidation.collateral_share_receiver = Some(profile);
        receipt.request.swap_args = Some(swap_request());
        receipt.liquidation_result.as_mut().unwrap().collateral_share_receiver = Some(profile);

        let row = accepted_row(receipt).await;
        assert_eq!(row.status, ResultStatus::HeldAsShares);
        let wrapper = crate::wal::decode_receipt_wrapper(&row).unwrap().unwrap();
        let holding = wrapper.share_holding.expect("share holding");
        assert_eq!(holding.profile, profile);
        assert_eq!(holding.pool, principal("hnnn4-iyaaa-aaaar-qb4bq-cai"));
        assert_eq!(holding.seized, Nat::from(100_000u64));
        assert_eq!(holding.remaining(), Nat::from(100_000u64));
        assert_eq!(holding.open, None);
    }

    /// Holds the value of `collateral_received_as_shares_native`.
    /// Since pool commit 76723189, a share payout reports 0 tokens.
    #[tokio::test]
    async fn a_share_payout_holds_the_share_value_that_the_canister_reports() {
        let profile = principal("hnnn4-iyaaa-aaaar-qb4bq-cai");
        let mut receipt = receipt(42);
        receipt.request.liquidation.collateral_share_receiver = Some(profile);
        receipt.request.swap_args = Some(swap_request());
        let result = receipt.liquidation_result.as_mut().unwrap();
        result.collateral_share_receiver = Some(profile);
        result.amounts.collateral_received = Nat::from(0u8);
        result.amounts.collateral_received_as_shares_native = Some(Nat::from(192_630_288u64));

        let row = accepted_row(receipt).await;
        assert_eq!(row.status, ResultStatus::HeldAsShares);
        let wrapper = crate::wal::decode_receipt_wrapper(&row).unwrap().unwrap();
        let holding = wrapper.share_holding.expect("share holding");
        assert_eq!(holding.seized, Nat::from(192_630_288u64));
        assert_eq!(holding.remaining(), Nat::from(192_630_288u64));
    }

    /// Parks a nonzero payout with no credited profile for reconciliation.
    #[tokio::test]
    async fn a_missing_credited_profile_with_collateral_parks_the_row() {
        let mut receipt = receipt(42);
        receipt.request.liquidation.collateral_share_receiver = Some(Principal::anonymous());
        receipt.request.swap_args = Some(swap_request());

        let row = accepted_row(receipt).await;
        assert_eq!(row.status, ResultStatus::OperatorRequired);
        assert_eq!(row.last_error.as_deref(), Some(super::SHARE_PROFILE_MISMATCH));
        let wrapper = crate::wal::decode_receipt_wrapper(&row).unwrap().unwrap();
        assert!(wrapper.share_holding.is_none());
    }

    /// Finishes a share request with no seized collateral even without a credited profile.
    #[tokio::test]
    async fn a_share_request_without_seized_collateral_needs_no_transfer() {
        let mut receipt = receipt(42);
        receipt.request.liquidation.collateral_share_receiver = Some(Principal::anonymous());
        let result = receipt.liquidation_result.as_mut().unwrap();
        result.amounts.collateral_received = Nat::from(0u8);
        result.collateral_tx.status = TransferStatus::Pending;

        let row = accepted_row(receipt).await;
        assert_eq!(row.status, ResultStatus::Enqueued);
        assert_eq!(row.last_error, None);
    }

    #[tokio::test]
    async fn failed_and_recovered_intents_never_create_execution_rows() {
        let temp = tempfile::NamedTempFile::new().expect("temporary database");
        let path = temp.path().to_str().expect("database path");
        let store = SqliteWalStore::new(path).expect("store");

        store
            .create_submitting("failed", &request())
            .await
            .expect("failed intent");
        store
            .mark_failed("failed", None, None, "canister rejected request")
            .await
            .expect("mark failed");
        store
            .create_submitting("stale", &request())
            .await
            .expect("stale intent");
        assert_eq!(
            store
                .recover_submitting_as_ambiguous("process restarted during submission")
                .await
                .expect("recover stale intents"),
            1
        );

        assert_eq!(
            store.get_intent("failed").await.unwrap().unwrap().status,
            LiquidationIntentStatus::Failed
        );
        assert_eq!(
            store.get_intent("stale").await.unwrap().unwrap().status,
            LiquidationIntentStatus::Ambiguous
        );
        assert!(store.list_recent(10).unwrap().is_empty());
    }

    #[tokio::test]
    async fn failed_execution_insert_rolls_back_acceptance() {
        use diesel::connection::SimpleConnection;
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        let store = SqliteWalStore::new(path).unwrap();
        store.create_submitting("intent", &request()).await.unwrap();
        store.get_conn().unwrap().batch_execute(
            "CREATE TRIGGER refuse_execution BEFORE INSERT ON liquidation_results BEGIN SELECT RAISE(ABORT, 'test failure'); END;",
        ).unwrap();

        assert!(store.mark_accepted("intent", "42", &receipt(42)).await.is_err());
        assert_eq!(store.get_intent("intent").await.unwrap().unwrap().status, LiquidationIntentStatus::Submitting);
        store.mark_ambiguous("intent", "execution insert failed", Some(receipt(42))).await.unwrap();
        drop(store);
        let reopened = SqliteWalStore::new(path).unwrap();
        let intent = reopened.get_intent("intent").await.unwrap().unwrap();
        assert_eq!(intent.status, LiquidationIntentStatus::Ambiguous);
        assert_eq!(intent.liquidation_id.as_deref(), Some("42"));
        let saved: ExecutionReceipt = serde_json::from_str(intent.receipt_json.as_deref().unwrap()).unwrap();
        assert_eq!(saved.liquidation_result.unwrap().id, Nat::from(42u64));
        assert!(reopened.get_result("42").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn read_only_store_reads_but_cannot_change_intents_or_control_state() {
        let temp = tempfile::NamedTempFile::new().expect("temporary database");
        let path = temp.path().to_str().expect("database path");
        let writer = SqliteWalStore::new(path).expect("writer");
        writer.create_submitting("intent", &request()).await.expect("intent");
        writer.set_daemon_paused(true).expect("pause state");

        let reader =
            SqliteWalStore::new_read_only_with_busy_timeout(path, 5_000).expect("read-only store");
        assert!(reader.get_intent("intent").await.unwrap().is_some());
        assert!(reader.daemon_paused().expect("read pause state"));
        assert!(reader.mark_ambiguous("intent", "must fail", None).await.is_err());
        assert!(reader.set_daemon_paused(false).is_err());
    }
}
