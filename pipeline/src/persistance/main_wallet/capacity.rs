//! Accounts for Main funds that remain spendable while a debit or incoming credit is uncertain.
use super::*;
use crate::{
    liquidation::{
        funding_policy::SelectedFunding,
        share_position_adapter::ledger_of,
        supply_service::{SupplyOperation, SupplyPhase},
    },
    persistance::{liquidation_intake::open_intents, supply_records::main_deposit_ledger},
    utils::nat_saturating_sub,
};
use diesel::sql_types::{Bool, Nullable};
use ic_agent::agent::signed::SignedUpdate;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use candid::Encode;
use icrc_ledger_types::icrc1::account::Account;

#[derive(QueryableByName)]
pub(crate) struct Balance {
    #[diesel(sql_type = Text)]
    owner: String,
    #[diesel(sql_type = Text)]
    network: String,
    #[diesel(sql_type = BigInt)]
    revision: i64,
    #[diesel(sql_type = Text)]
    available: String,
    #[diesel(sql_type = Text)]
    observed: String,
    #[diesel(sql_type = Nullable<Text>)]
    cutoff: Option<String>,
    #[diesel(sql_type = Bool)]
    pending: bool,
}

#[derive(QueryableByName)]
struct Claim {
    #[diesel(sql_type = Text)]
    id: String,
    #[diesel(sql_type = Text)]
    amount: String,
}

fn balance(conn: &mut SqliteConnection, ledger: Principal) -> Result<Option<Balance>> {
    Ok(diesel::sql_query("SELECT * FROM main_capacity WHERE ledger = ?")
        .bind::<Text, _>(ledger.to_text())
        .get_result(conn)
        .optional()?)
}

fn claims(conn: &mut SqliteConnection, ledger: Principal) -> Result<Vec<Claim>> {
    Ok(diesel::sql_query("SELECT id, amount FROM main_claims WHERE ledger = ?")
        .bind::<Text, _>(ledger.to_text())
        .load(conn)?)
}

pub(in crate::persistance) fn changed(conn: &mut SqliteConnection, ledger: Principal) -> Result<()> {
    diesel::sql_query("UPDATE main_capacity SET revision = revision + 1 WHERE ledger = ?")
        .bind::<Text, _>(ledger.to_text())
        .execute(conn)?;
    Ok(())
}

pub(in crate::persistance) fn reserve(
    conn: &mut SqliteConnection,
    ledger: Principal,
    id: &str,
    required: &Nat,
    ingress: Option<&SignedUpdate>,
) -> Result<()> {
    let saved = balance(conn, ledger)?.ok_or(MainWalletHold::Unverified(ledger))?;
    let available = Nat::parse(saved.available.as_bytes())?;
    ensure!(
        *required <= available,
        MainWalletHold::Insufficient {
            ledger,
            available,
            required: required.clone()
        }
    );
    diesel::sql_query("INSERT INTO main_claims(id, ledger, amount, ingress) VALUES(?,?,?,?)")
        .bind::<Text, _>(id)
        .bind::<Text, _>(ledger.to_text())
        .bind::<Text, _>(required.0.to_string())
        .bind::<Nullable<Text>, _>(ingress.map(serde_json::to_string).transpose()?)
        .execute(conn)?;
    write_available(conn, ledger, available - required.clone())
}

fn write_available(conn: &mut SqliteConnection, ledger: Principal, amount: Nat) -> Result<()> {
    diesel::sql_query("UPDATE main_capacity SET revision = revision + 1, available = ? WHERE ledger = ?")
        .bind::<Text, _>(amount.0.to_string())
        .bind::<Text, _>(ledger.to_text())
        .execute(conn)?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) enum Outcome {
    Debited,
    Refused,
}

/// Retires a debit once and restores the claimed amount only for a proven refusal.
pub(in crate::persistance) fn settle(conn: &mut SqliteConnection, id: &str, outcome: Outcome) -> Result<()> {
    #[derive(QueryableByName)]
    struct Debit {
        #[diesel(sql_type = Text)]
        ledger: String,
        #[diesel(sql_type = Text)]
        amount: String,
    }
    let Some(claim) = diesel::sql_query("SELECT ledger, amount FROM main_claims WHERE id = ?")
        .bind::<Text, _>(id)
        .get_result::<Debit>(conn)
        .optional()?
    else {
        return Ok(());
    };
    let ledger = Principal::from_text(claim.ledger)?;
    diesel::sql_query("DELETE FROM main_claims WHERE id = ?")
        .bind::<Text, _>(id)
        .execute(conn)?;
    match outcome {
        Outcome::Debited => changed(conn, ledger),
        Outcome::Refused => {
            let saved = balance(conn, ledger)?.ok_or(MainWalletHold::Unverified(ledger))?;
            let free = Nat::parse(saved.available.as_bytes())? + Nat::parse(claim.amount.as_bytes())?;
            write_available(conn, ledger, free.min(Nat::parse(saved.observed.as_bytes())?))
        }
    }
}

pub(in crate::persistance) fn deposit(conn: &mut SqliteConnection, op: &SupplyOperation) -> Result<()> {
    let id = &op.request.id;
    if let Some(refill) = &op.resupply {
        let ledger = ledger_of(&refill.proceeds.token).map_err(anyhow::Error::msg)?;
        return changed(conn, ledger);
    }
    if let Some(ledger) = main_deposit_ledger(op) {
        if claims(conn, ledger)?.iter().any(|claim| claim.id == *id) {
            return Ok(());
        }
        if let Some(amount) = &op.main_debit {
            return reserve(conn, ledger, id, amount, None);
        }
        ensure!(
            !main_withdrawal_pending(conn, ledger)?,
            MainWalletHold::Withdrawal(ledger)
        );
        ensure!(
            !wallet_receipt_pending(conn, ledger)?,
            MainWalletHold::UnsettledProceeds(ledger)
        );
    } else if matches!(op.phase, SupplyPhase::Crediting { .. } | SupplyPhase::Completed { .. }) {
        settle(conn, id, Outcome::Debited)?;
    } else if matches!(op.phase, SupplyPhase::Rejected { .. }) {
        settle(conn, id, Outcome::Refused)?;
    }
    Ok(())
}

fn spendable(previous: Nat, observed: &Nat, reserved: &Nat, claimed: &Nat, incoming: Option<Nat>) -> Nat {
    let free = nat_saturating_sub(observed, reserved);
    let known = previous.min(free.clone());
    match incoming {
        None => known,
        Some(bound) => known.max(nat_saturating_sub(&free, &(bound + claimed.clone()))),
    }
}

impl SqliteWalStore {
    pub(crate) fn reserve_fee(&self, ledger: Principal, id: &str, fee: &Nat, update: &SignedUpdate) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?
            .immediate_transaction(|conn| reserve(conn, ledger, id, fee, Some(update)))
    }

    pub(crate) fn finish_fee(&self, id: &str, debited: bool) -> Result<()> {
        self.ensure_writable()?;
        let outcome = if debited { Outcome::Debited } else { Outcome::Refused };
        self.get_conn()?.immediate_transaction(|conn| settle(conn, id, outcome))
    }

    /// Retires expired approvals as spent before a fresh balance can restore any unused fee.
    fn expire_approvals(conn: &mut SqliteConnection, ledger: Principal) -> Result<()> {
        #[derive(QueryableByName)]
        struct Approval {
            #[diesel(sql_type = Text)]
            id: String,
            #[diesel(sql_type = Text)]
            ingress: String,
        }
        let horizon = now_ts()
            .saturating_sub(crate::liquidation::supply_service::CLOCK_MARGIN_SECS)
            .max(0) as u64;
        let approvals = diesel::sql_query(
            "SELECT id, ingress FROM main_claims WHERE ledger = ? AND id GLOB 'approval/*' AND ingress IS NOT NULL",
        )
        .bind::<Text, _>(ledger.to_text())
        .load::<Approval>(conn)?;
        for approval in approvals {
            let update: SignedUpdate = serde_json::from_str(&approval.ingress)?;
            if update.ingress_expiry < horizon.saturating_mul(1_000_000_000) {
                settle(conn, &approval.id, Outcome::Debited)?;
            }
        }
        Ok(())
    }

    pub(crate) fn begin_main_read(&self, network: &str, owner: Principal, ledger: Principal) -> Result<i64> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            diesel::sql_query("INSERT OR IGNORE INTO main_capacity(ledger, owner, network) VALUES(?,?,?)")
                .bind::<Text, _>(ledger.to_text())
                .bind::<Text, _>(owner.to_text())
                .bind::<Text, _>(network)
                .execute(conn)?;
            Self::expire_approvals(conn, ledger)?;
            let row = balance(conn, ledger)?.ok_or(MainWalletHold::Unverified(ledger))?;
            ensure!(
                row.network == network && row.owner == owner.to_text(),
                MainWalletHold::Unverified(ledger)
            );
            Ok(row.revision)
        })
    }

    pub(crate) fn finish_main_read(
        &self,
        ledger: Principal,
        revision: i64,
        observed: &Nat,
        cutoff: Option<u64>,
    ) -> Result<Nat> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let row = balance(conn, ledger)?.ok_or(MainWalletHold::Unverified(ledger))?;
            if row.revision != revision {
                return Ok(Nat::parse(row.available.as_bytes())?.min(observed.clone()));
            }
            let owner = Principal::from_text(&row.owner)?;
            let reserved = reserved_proceeds(conn, ledger, owner, None)?;
            let active = claims(conn, ledger)?;
            let mut claimed = Nat::from(0u8);
            for claim in &active {
                claimed += Nat::parse(claim.amount.as_bytes())?;
            }
            for entry in open_intents(conn, true)? {
                if entry.request.funding == SelectedFunding::Wallet && ledger_of(&entry.request.debt_asset).ok() == Some(ledger)
                    && !active.iter().any(|claim| claim.id == entry.id) {
                    claimed += entry.request.liquidation.debt_amount + entry.request.debt_asset.fee();
                }
            }
            for row in diesel::sql_query("SELECT state_json FROM main_wallet_withdrawals WHERE prepared = 1 AND ledger = ?")
                .bind::<Text, _>(ledger.to_text()).load::<SavedWithdrawal>(conn)? {
                let withdrawal: MainWithdrawal = serde_json::from_str(&row.state_json)?;
                if !active.iter().any(|claim| claim.id == withdrawal.id) {
                    let prepared = withdrawal.prepared.ok_or(MainWalletHold::Unverified(ledger))?;
                    let send = liquidium_pipeline_connectors::outbound::IcpSend::from_prepared(&prepared)
                        .map_err(anyhow::Error::msg)?;
                    let fee = send.fee.clone().ok_or(MainWalletHold::Unverified(ledger))?;
                    claimed += send.amount + fee;
                }
            }
            if super::super::supply_records::legacy_deposit_in_funding(conn, owner, ledger)? {
                return Err(MainWalletHold::Unverified(ledger).into());
            }
            let incoming = super::super::resupply::wallet_receipt_bound(conn, ledger)?;
            let pending = incoming.is_none();
            let previous = Nat::parse(row.available.as_bytes())?;
            let available = spendable(previous, observed, &reserved, &claimed, incoming);
            let cutoff = if pending { row.cutoff } else { cutoff.map(|block| block.to_string()) };
            diesel::sql_query("UPDATE main_capacity SET available = ?, observed = ?, cutoff = ?, pending = ?, revision = revision + 1 WHERE ledger = ?")
                .bind::<Text, _>(available.0.to_string()).bind::<Text, _>(observed.0.to_string())
                .bind::<Nullable<Text>, _>(cutoff).bind::<Bool, _>(pending).bind::<Text, _>(ledger.to_text()).execute(conn)?;
            Ok(available)
        })
    }

    pub(crate) async fn refresh_main<A: PipelineAgent>(
        &self,
        agent: &A,
        network: &str,
        owner: Principal,
        ledger: Principal,
    ) -> Result<Nat> {
        let revision = self.begin_main_read(network, owner, ledger)?;
        let observed: Nat = agent
            .call_update(&ledger, "icrc1_balance_of", Encode!(&Account::from(owner))?)
            .await
            .map_err(anyhow::Error::msg)?;
        let cutoff = ledger_cutoff(agent, ledger).await;
        self.finish_main_read(ledger, revision, &observed, cutoff)
    }

    pub(crate) fn main_preview(&self, ledger: Principal, owner: Principal, observed: &Nat) -> Result<Nat> {
        let mut conn = self.get_conn()?;
        if self.is_read_only() && !super::super::resupply::table_exists(&mut conn, "main_capacity")? {
            drop(conn);
            return Ok(if self.wallet_funding_is_held(ledger)? {
                Nat::default()
            } else {
                observed.clone()
            });
        }
        let saved = balance(&mut conn, ledger)?;
        let Some(row) = saved else {
            if wallet_receipt_pending(&mut conn, ledger)?
                || wallet_payment_pending(&mut conn, ledger)?
                || main_withdrawal_pending(&mut conn, ledger)?
            {
                return Ok(Nat::default());
            }
            return Ok(nat_saturating_sub(
                observed,
                &reserved_proceeds(&mut conn, ledger, owner, None)?,
            ));
        };
        ensure!(row.owner == owner.to_text(), MainWalletHold::Unverified(ledger));
        Ok(Nat::parse(row.available.as_bytes())?.min(observed.clone()))
    }
}

/// Anchors later top-ups beyond every block that could already be in this balance.
pub(crate) async fn ledger_cutoff<A: PipelineAgent>(agent: &A, ledger: Principal) -> Option<u64> {
    #[derive(candid::CandidType, Deserialize)]
    struct Tip {
        log_length: Nat,
    }
    #[derive(candid::CandidType)]
    struct Range {
        start: Nat,
        length: Nat,
    }
    let ranges = vec![Range {
        start: Nat::default(),
        length: Nat::default(),
    }];
    let arg = Encode!(&ranges).ok()?;
    let tip = tokio::time::timeout(
        std::time::Duration::from_secs(4),
        agent.call_update::<Tip>(&ledger, "icrc3_get_blocks", arg),
    )
    .await
    .ok()?
    .ok()?;
    u64::try_from(&tip.log_length.0).ok()
}

impl SqliteWalStore {
    pub(crate) fn wallet_details(&self, ledger: Principal) -> Result<Option<String>> {
        let mut conn = self.get_conn()?;
        let Some(row) = balance(&mut conn, ledger)? else {
            return Ok(None);
        };
        let mut details = format!("Main verified free {} raw", row.available);
        if row.pending {
            details.push_str(" · top-ups require verification");
        }
        for claim in claims(&mut conn, ledger)? {
            details.push_str(&format!(" · claimed {} by {}", claim.amount, claim.id));
        }
        Ok(Some(details))
    }

    /// Records a distinct verified top-up while automatic balance increases are suspended.
    pub(crate) fn match_topup(
        &self,
        network: &str,
        owner: Principal,
        ledger: Principal,
        block: u64,
        amount: &Nat,
        observed: &Nat,
        revision: i64,
    ) -> Result<()> {
        self.ensure_writable()?;
        self.get_conn()?.immediate_transaction(|conn| {
            let row = balance(conn, ledger)?.ok_or(MainWalletHold::Unverified(ledger))?;
            ensure!(
                row.network == network && row.owner == owner.to_text() && row.revision == revision,
                MainWalletHold::Unverified(ledger)
            );
            ensure!(
                row.pending && wallet_receipt_pending(conn, ledger)?,
                "refresh Main normally when proceeds are settled"
            );
            ensure!(
                row.cutoff
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_some_and(|first| block >= first),
                "top-up may already be included in the verified balance"
            );
            let reserved = reserved_proceeds(conn, ledger, owner, None)?;
            let free = Nat::parse(row.available.as_bytes())? + amount.clone();
            ensure!(
                free.clone() + reserved <= *observed,
                "top-up is not reflected in the spendable balance"
            );
            diesel::sql_query("INSERT INTO main_topups(ledger, block, amount) VALUES(?,?,?)")
                .bind::<Text, _>(ledger.to_text())
                .bind::<Text, _>(block.to_string())
                .bind::<Text, _>(amount.0.to_string())
                .execute(conn)?;
            write_available(conn, ledger, free)
        })
    }
}

#[cfg(test)]
#[path = "tests/capacity.rs"]
mod tests;
