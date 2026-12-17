//! Finds the result of a liquidation call whose answer the bot did not get, and makes the missing row.
//! The offer transfer on the debt ledger has the liquidation id as memo, so the ledger connects the journal entry to the canister result.
use std::collections::HashSet;
use std::sync::Arc;

use candid::Principal;
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::LedgerHistoryBackend;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use tracing::{info, warn};

use crate::executors::executor::ExecutorRequest;
use crate::liquidation::funding_policy::SelectedFunding;
use crate::liquidation::lending_queries::get_liquidation;
use crate::persistance::{LiquidationIntentRecord, LiquidationIntentStore, WalStore};
use crate::stages::executor::{ExecutionReceipt, ExecutionStatus};
use crate::utils::now_ts;
use crate::watchdog::{Watchdog, WatchdogEvent, noop_watchdog};

#[path = "offer_matching.rs"]
mod offer_matching;
#[path = "supply_ingress.rs"]
mod supply_ingress;
pub(crate) use supply_ingress::SupplyIntentDecision;
use offer_matching::{OfferQuery, OfferTransfer, choose_offer, confirms, offer_candidates, shared_ids};

/// How many of the newest transactions of the liquidator one search reads.
const OFFER_SCAN_DEPTH: u64 = 200;
/// The recovery leaves an older entry to an operator, who possibly moved its collateral by hand already.
const MAX_ENTRY_AGE_SECS: i64 = 7 * 24 * 3_600;

/// What one run of the recovery did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RecoverySummary {
    /// Entries that now have a row.
    pub recovered: usize,
    /// Entries whose liquidation failed in the canister. They are closed.
    pub failed: usize,
    /// Entries that stay open, for the next run or for an operator.
    pub open: usize,
}

/// Releases claims only for certified routing failures that precede execution.
fn rejected_before_execution(status: &ic_agent::agent::RequestStatusResponse) -> bool {
    use ic_agent::agent::{RejectCode, RequestStatusResponse};
    matches!(status, RequestStatusResponse::Rejected(rejection) if rejection.reject_code == RejectCode::DestinationInvalid)
}

/// What the recovery did with one journal entry.
enum Resolution {
    Recovered,
    Failed,
    Open,
}

/// One journal entry and the ids that can be its offer, before the recovery picks one.
struct Searched<'a> {
    entry: &'a LiquidationIntentRecord,
    request: ExecutorRequest,
    candidates: Vec<u128>,
    /// True for an entry older than `MAX_ENTRY_AGE_SECS`. Its candidates still count, but the recovery never closes it.
    expired: bool,
}

pub struct IntentRecovery<A: PipelineAgent, D: LiquidationIntentStore + WalStore> {
    agent: Arc<A>,
    store: Arc<D>,
    history: Arc<dyn LedgerHistoryBackend>,
    lending_canister: Principal,
    /// The account that pays the offers.
    liquidator: Principal,
    watchdog: Arc<dyn Watchdog>,
}

impl<A: PipelineAgent, D: LiquidationIntentStore + WalStore> IntentRecovery<A, D> {
    pub fn new(
        agent: Arc<A>,
        store: Arc<D>,
        history: Arc<dyn LedgerHistoryBackend>,
        lending_canister: Principal,
        liquidator: Principal,
    ) -> Self {
        Self {
            agent,
            store,
            history,
            lending_canister,
            liquidator,
            watchdog: noop_watchdog(),
        }
    }

    pub fn with_watchdog(mut self, watchdog: Arc<dyn Watchdog>) -> Self {
        self.watchdog = watchdog;
        self
    }

    /// Tries to close wallet-funded journal entries with unknown outcomes using ledger evidence.
    /// A failed search also leaves open each entry that can have the same offer transfer, except one that holds its id.
    pub async fn resolve_ambiguous(&self) -> Result<RecoverySummary, String> {
        let entries = self.store.list_ambiguous().await.map_err(|error| error.to_string())?;
        let mut searched = Vec::with_capacity(entries.len());
        let mut unsearched_requests = Vec::new();
        let mut summary = RecoverySummary::default();
        let mut unresolved_supply = 0;
        for entry in &entries {
            let request = match serde_json::from_str::<ExecutorRequest>(&entry.request_json) {
                Ok(request) => request,
                Err(error) => {
                    warn!(
                        intent_id = %entry.intent_id,
                        "[recovery] entry stays open: the saved request cannot be read: {error}"
                    );
                    unsearched_requests.push(None);
                    continue;
                }
            };
            // Supply recovery reads certified ingress status in its own loop.
            if matches!(request.funding, SelectedFunding::Supply { .. }) {
                unresolved_supply += 1;
                continue;
            }
            match self.wallet_status(entry, &request).await {
                Ok(Resolution::Recovered) => {
                    summary.recovered += 1;
                    continue;
                }
                Ok(Resolution::Failed) => {
                    summary.failed += 1;
                    continue;
                }
                Ok(Resolution::Open) => {}
                Err(error) => warn!(intent_id = %entry.intent_id, "wallet status unavailable: {error}"),
            }
            match self.search(entry, &request).await {
                Ok(found) => searched.push(found),
                Err(error) => {
                    warn!(intent_id = %entry.intent_id, "[recovery] entry stays open: {error}");
                    unsearched_requests.push(Some(request));
                }
            }
        }
        let shared = shared_ids(searched.iter().map(|found| found.candidates.as_slice()));
        summary.open += unsearched_requests.len() + unresolved_supply;
        for found in searched {
            let intent_id = found.entry.intent_id.clone();
            // The id of an entry comes from the answer of its call, so an unsearched entry cannot have that transfer.
            let holds_id = found.entry.liquidation_id.is_some();
            let competing_unsearched = unsearched_requests.iter().any(|request| {
                request.as_ref().is_none_or(|request| {
                    request.liquidation.debt_pool_id == found.request.liquidation.debt_pool_id
                        && request.liquidation.debt_amount == found.request.liquidation.debt_amount
                })
            });
            if !holds_id && competing_unsearched {
                summary.open += 1;
                warn!(
                    intent_id = %intent_id,
                    "[recovery] entry stays open: a possible competing entry has no search result"
                );
                continue;
            }
            match self.resolve(found, &shared).await {
                Ok(Resolution::Recovered) => summary.recovered += 1,
                Ok(Resolution::Failed) => summary.failed += 1,
                Ok(Resolution::Open) => summary.open += 1,
                Err(error) => {
                    summary.open += 1;
                    warn!(intent_id = %intent_id, "[recovery] entry stays open: {error}");
                }
            }
        }
        Ok(summary)
    }

    /// Checks the original wallet ingress before searching ledger transfers.
    async fn wallet_status(
        &self,
        entry: &LiquidationIntentRecord,
        request: &ExecutorRequest,
    ) -> anyhow::Result<Resolution> {
        use ic_agent::agent::{EnvelopeContent, RequestStatusResponse};
        use liquidium_pipeline_core::types::protocol_types::{LiquidationResult, ProtocolError};
        let Some(update) = self.store.wallet_ingress(&entry.intent_id).await? else {
            return Ok(Resolution::Open);
        };
        let content = EnvelopeContent::Call {
            nonce: update.nonce.clone(),
            ingress_expiry: update.ingress_expiry,
            sender: update.sender,
            canister_id: update.canister_id,
            method_name: update.method_name.clone(),
            arg: update.arg.clone(),
        };
        anyhow::ensure!(
            update.sender == self.liquidator
                && update.canister_id == self.lending_canister
                && update.effective_canister_id == self.lending_canister
                && update.method_name == "liquidate_with_slippage"
                && update.request_id == content.to_request_id()
                && update.arg == candid::encode_args((&request.liquidation, &request.min_collateral_amount))?,
            "wallet ingress differs from saved intent"
        );
        let status = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.agent
                .read_ingress_status(self.lending_canister, &update.request_id),
        )
        .await??;
        let result = match status {
            RequestStatusResponse::Replied(reply) => {
                candid::decode_one::<Result<LiquidationResult, ProtocolError>>(&reply.arg)?.ok()
            }
            status if rejected_before_execution(&status) => None,
            _ => return Ok(Resolution::Open),
        };
        let Some(result) = result else {
            anyhow::ensure!(
                entry.liquidation_id.is_none() && entry.receipt_json.is_none(),
                "conflicting wallet receipt"
            );
            self.store
                .mark_failed(&entry.intent_id, None, None, "certified wallet refusal")
                .await?;
            return Ok(Resolution::Failed);
        };
        let id = result.id.to_string();
        let receipt = ExecutionReceipt::from_result(request.clone(), result);
        if let ExecutionStatus::FailedLiquidation(error) = &receipt.status {
            let error = error.clone();
            self.store
                .mark_failed(&entry.intent_id, Some(id), Some(receipt), &error)
                .await?;
            return Ok(Resolution::Failed);
        }
        self.store.mark_accepted(&entry.intent_id, &id, &receipt).await?;
        Ok(Resolution::Recovered)
    }

    /// Returns the entry with the ids that can be its offer.
    /// An entry that already holds an id, because its row write failed, has only that id.
    async fn search<'a>(
        &self,
        entry: &'a LiquidationIntentRecord,
        request: &ExecutorRequest,
    ) -> Result<Searched<'a>, String> {
        let expired = now_ts() - entry.created_at > MAX_ENTRY_AGE_SECS;
        let searched = |candidates| Searched {
            entry,
            request: request.clone(),
            candidates,
            expired,
        };
        if let Some(held) = &entry.liquidation_id {
            let id: u128 = held
                .parse()
                .map_err(|error| format!("the saved liquidation id {held} cannot be read: {error}"))?;
            // A row for the id means that the answer was saved after all, so there is nothing to recover.
            let candidates = if self.is_held_elsewhere(id, entry).await? {
                Vec::new()
            } else {
                vec![id]
            };
            return Ok(searched(candidates));
        }
        let ChainToken::Icp { ledger, .. } = &request.debt_asset else {
            // No offer transfer of this entry can be on an ICP ledger, so it competes for none.
            return Ok(searched(Vec::new()));
        };
        let account = Account {
            owner: self.liquidator,
            subaccount: None,
        };
        let transfers = self
            .history
            .recent_transfers(*ledger, account, OFFER_SCAN_DEPTH)
            .await?;
        let query = OfferQuery {
            liquidator: self.liquidator,
            debt_pool: request.liquidation.debt_pool_id,
            offer: request.liquidation.debt_amount.clone(),
            created_at: entry.created_at,
        };
        let mut candidates = Vec::new();
        for id in offer_candidates(&query, &transfers) {
            if !self.is_held_elsewhere(id, entry).await? {
                candidates.push(id);
            }
        }
        Ok(searched(candidates))
    }

    /// True when a row or another journal entry already holds liquidation `id`.
    /// A failed liquidation has no row, but its entry keeps the id.
    async fn is_held_elsewhere(&self, id: u128, entry: &LiquidationIntentRecord) -> Result<bool, String> {
        let id = id.to_string();
        if self
            .store
            .get_result(&id)
            .await
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Ok(true);
        }
        let holder = self
            .store
            .intent_for_liquidation(&id)
            .await
            .map_err(|error| error.to_string())?;
        Ok(holder.is_some_and(|holder| holder.intent_id != entry.intent_id))
    }

    async fn resolve(&self, found: Searched<'_>, shared: &HashSet<u128>) -> Result<Resolution, String> {
        let Searched {
            entry,
            request,
            candidates,
            expired,
        } = found;
        // An operator possibly moved the collateral of an old entry by hand, so the recovery makes no row for it.
        if expired {
            return Ok(Resolution::Open);
        }
        let id = match choose_offer(&candidates, shared) {
            OfferTransfer::Found(id) => id,
            // The index can be behind, so a missing transfer closes nothing.
            OfferTransfer::NotFound => return Ok(Resolution::Open),
            OfferTransfer::Ambiguous => {
                return Err(format!(
                    "{} offer transfers fit this entry: {candidates:?}",
                    candidates.len()
                ));
            }
            OfferTransfer::Shared(id) => {
                return Err(format!(
                    "the offer transfer of liquidation {id} also fits another open entry"
                ));
            }
        };

        // The lending canister must agree with the ledger before the bot saves anything.
        let result = get_liquidation(self.agent.as_ref(), &self.lending_canister, id).await?;
        confirms(&request, id, &result)
            .map_err(|mismatch| format!("liquidation {id} does not fit the saved request: {mismatch:?}"))?;

        let receipt = ExecutionReceipt::from_result(request, result);
        if let ExecutionStatus::FailedLiquidation(error) = &receipt.status {
            let error = error.clone();
            self.store
                .mark_failed(&entry.intent_id, Some(id.to_string()), Some(receipt), &error)
                .await
                .map_err(|store_error| store_error.to_string())?;
            info!(intent_id = %entry.intent_id, liq_id = id, "[recovery] the interrupted liquidation failed in the canister: {error}");
            return Ok(Resolution::Failed);
        }
        self.store
            .mark_accepted(&entry.intent_id, &id.to_string(), &receipt)
            .await
            .map_err(|store_error| store_error.to_string())?;
        let details = format!(
            "liquidation {id} ran while its answer was lost; the bot found it by the offer transfer and made its row"
        );
        info!(event = "liquidation_recovered", intent_id = %entry.intent_id, liq_id = id, "[recovery] ✅ {details}");
        self.watchdog
            .notify(WatchdogEvent::Lifecycle {
                state: "interrupted liquidation recovered".to_string(),
                details,
            })
            .await;
        Ok(Resolution::Recovered)
    }
}

#[cfg(test)]
#[path = "tests/mod.rs"]
mod tests;
