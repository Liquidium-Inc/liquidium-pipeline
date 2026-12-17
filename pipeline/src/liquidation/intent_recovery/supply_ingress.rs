use std::time::Duration;

use anyhow::{Context, Result, ensure};
use candid::{Encode, Nat, Principal};
use ic_agent::agent::RequestStatusResponse;
use liquidium_pipeline_connectors::{
    lending::{accepted_supply_liquidation, decode_supply_liquidation, saved_supply_authorization},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::{
    lending_bindings::{ProtocolEvent, ProtocolEventType},
    protocol_types::SupplyFundedLiquidationResult,
};
use tracing::{debug, info, warn};

use super::{IntentRecovery, MAX_ENTRY_AGE_SECS, RecoverySummary, Resolution};
use crate::{
    executors::executor::ExecutorRequest,
    liquidation::funding_policy::SelectedFunding,
    persistance::{LiquidationIntentRecord, LiquidationIntentStatus, LiquidationIntentStore, WalStore},
    stages::executor::ExecutionReceipt,
    utils::now_ts,
    watchdog::WatchdogEvent,
};

const INGRESS_STATUS_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) enum SupplyIntentDecision {
    Landed { event: u128 },
    Absent { evidence: String },
}

impl<A: PipelineAgent, D: LiquidationIntentStore + WalStore> IntentRecovery<A, D> {
    /// Reconciles supply-funded intents using saved receipts or the original certified ingress reply.
    pub async fn resolve_ambiguous_supply(&self) -> Result<RecoverySummary> {
        let entries = self.store.list_ambiguous_supply().await?;
        let mut summary = RecoverySummary::default();
        for entry in &entries {
            match self.resolve_supply_intent(entry).await {
                Ok(Resolution::Recovered) => summary.recovered += 1,
                Ok(Resolution::Failed) => summary.failed += 1,
                Ok(Resolution::Open) => summary.open += 1,
                Err(error) => {
                    summary.open += 1;
                    warn!(intent_id = %entry.intent_id, "[recovery] supply intent stays open: {error:#}");
                }
            }
        }
        Ok(summary)
    }

    /// Reconciles an expired ingress with a matching Lending event or verified absence.
    pub(crate) async fn reconcile_supply_intent(&self, id: &str, decision: SupplyIntentDecision) -> Result<()> {
        let entry = self.store.get_intent(id).await?.context("supply intent not found")?;
        ensure!(
            matches!(
                entry.status,
                LiquidationIntentStatus::Ambiguous | LiquidationIntentStatus::Submitting
            ),
            "supply intent is already terminal"
        );
        let update = self
            .store
            .get_supply_ingress(id)
            .await?
            .context("saved supply ingress is missing")?;
        let authorization = saved_supply_authorization(self.lending_canister, &update)?;
        ensure!(
            update.sender == self.liquidator,
            "saved supply ingress has a different signer"
        );
        let expiry = i64::try_from(authorization.data.expiry_timestamp)?;
        const CLOCK_MARGIN_SECS: i64 = 120;
        ensure!(
            now_ts() > expiry.saturating_add(CLOCK_MARGIN_SECS),
            "saved supply ingress has not expired"
        );
        let request: ExecutorRequest = serde_json::from_str(&entry.request_json)?;
        let profile = authorization.data.funding_profile;
        ensure!(
            request.funding == (SelectedFunding::Supply { profile })
                && request.liquidation == authorization.data.liquidation
                && request.min_collateral_amount == authorization.data.min_collateral_amount,
            "saved supply ingress does not match the journaled request"
        );
        match decision {
            SupplyIntentDecision::Landed { event } => {
                let found: Option<ProtocolEvent> = self
                    .agent
                    .call_query(&self.lending_canister, "get_event", Encode!(&Nat::from(event))?)
                    .await
                    .map_err(anyhow::Error::msg)?;
                let found = found.context("Lending event was not found")?;
                let ProtocolEventType::LiquidationExecuted {
                    request: original,
                    result,
                } = found.event_type
                else {
                    anyhow::bail!("event does not record an executed liquidation");
                };
                let expected = &request.liquidation;
                let at = i64::try_from(found.timestamp)?;
                ensure!(
                    found.id == Nat::from(event)
                        && at >= entry.created_at.saturating_sub(CLOCK_MARGIN_SECS)
                        && at <= expiry.saturating_add(CLOCK_MARGIN_SECS)
                        && original.borrower == expected.borrower
                        && original.debt_pool_id == expected.debt_pool_id
                        && original.collateral_pool_id == expected.collateral_pool_id
                        && original.debt_amount == expected.debt_amount
                        && original.receiver_address == expected.receiver_address
                        && original.collateral_share_receiver == expected.collateral_share_receiver
                        && original.buy_bad_debt == expected.buy_bad_debt,
                    "Lending event does not match the saved supply ingress"
                );
                let liquidation_id = u128::try_from(&result.id.0)?;
                let result = crate::liquidation::lending_queries::get_supply_funded_liquidation(
                    self.agent.as_ref(),
                    &self.lending_canister,
                    liquidation_id,
                )
                .await
                .map_err(anyhow::Error::msg)?
                .map_err(|error| anyhow::anyhow!("Lending could not read the supply-funded result: {error:?}"))?;
                ensure!(
                    result.liquidation.id == liquidation_id,
                    "Lending returned a different liquidation ID"
                );
                self.finish_supply_intent(&entry, request, profile, result).await?;
            }
            SupplyIntentDecision::Absent { evidence } => {
                ensure!(
                    !evidence.trim().is_empty(),
                    "verified absence requires Lending evidence"
                );
                ensure!(
                    entry.receipt_json.is_none() && entry.liquidation_id.is_none(),
                    "intent already has an acceptance"
                );
                let status = tokio::time::timeout(
                    INGRESS_STATUS_TIMEOUT,
                    self.agent
                        .read_ingress_status(self.lending_canister, &update.request_id),
                )
                .await
                .context("supply ingress status check timed out")??;
                ensure!(
                    matches!(
                        status,
                        RequestStatusResponse::Unknown
                            | RequestStatusResponse::Done
                            | RequestStatusResponse::Rejected(_)
                    ),
                    "saved ingress has a reply or is still processing"
                );
                self.store.record_supply_intent_absent(id, &evidence).await?;
            }
        }
        Ok(())
    }

    async fn resolve_supply_intent(&self, entry: &LiquidationIntentRecord) -> Result<Resolution> {
        // Skips remote polling for old intents that have no saved acceptance.
        if entry.receipt_json.is_none() && now_ts() - entry.created_at > MAX_ENTRY_AGE_SECS {
            return Ok(Resolution::Open);
        }
        let request: ExecutorRequest =
            serde_json::from_str(&entry.request_json).context("decode saved supply liquidation request")?;
        let SelectedFunding::Supply { profile } = request.funding else {
            anyhow::bail!("saved supply ingress belongs to a wallet-funded request");
        };
        let update = self
            .store
            .get_supply_ingress(&entry.intent_id)
            .await?
            .context("saved supply ingress is missing")?;
        let authorization = saved_supply_authorization(self.lending_canister, &update)?;
        ensure!(
            authorization.data.funding_profile == profile
                && authorization.data.liquidation == request.liquidation
                && authorization.data.min_collateral_amount == request.min_collateral_amount,
            "saved supply ingress does not match the journaled request"
        );

        if let Some(result) = saved_supply_result(entry, &request)? {
            return self.finish_supply_intent(entry, request, profile, result).await;
        }

        let status = tokio::time::timeout(
            INGRESS_STATUS_TIMEOUT,
            self.agent
                .read_ingress_status(self.lending_canister, &update.request_id),
        )
        .await
        .context("supply ingress status check timed out")??;
        if super::rejected_before_execution(&status) && entry.liquidation_id.is_none() {
            self.store
                .mark_failed(&entry.intent_id, None, None, "certified routing rejection")
                .await?;
            return Ok(Resolution::Failed);
        }
        let RequestStatusResponse::Replied(reply) = status else {
            let expiry = authorization.data.expiry_timestamp;
            if now_ts() as u64 > expiry.saturating_add(120)
                && !matches!(
                    status,
                    RequestStatusResponse::Processing | RequestStatusResponse::Received
                )
            {
                return self.expired_supply(entry, &request, profile, expiry).await;
            }
            // Keeps a callback trap open because repayment may have already happened.
            debug!(intent_id = %entry.intent_id, ?status, "[recovery] supply ingress has no conclusive reply");
            return Ok(Resolution::Open);
        };
        match decode_supply_liquidation(&reply.arg)? {
            Ok(result) => self.finish_supply_intent(entry, request, profile, result).await,
            Err(refusal) => {
                ensure!(
                    entry.liquidation_id.is_none(),
                    "supply refusal conflicts with a saved liquidation ID"
                );
                // Lending returns a typed refusal before debiting supply.
                self.store
                    .mark_failed(&entry.intent_id, None, None, &format!("{refusal:?}"))
                    .await?;
                info!(intent_id = %entry.intent_id, ?refusal, "[recovery] Lending refused the supply liquidation");
                Ok(Resolution::Failed)
            }
        }
    }

    /// Checks Lending records and rules out any credit that could hide a supply debit.
    async fn expired_supply(
        &self,
        entry: &LiquidationIntentRecord,
        request: &ExecutorRequest,
        profile: Principal,
        expiry: u64,
    ) -> Result<Resolution> {
        use crate::liquidation::{
            lending_history::history,
            share_position_adapter::{ledger_of, read_share_position},
        };
        let id = &entry.intent_id;
        let expected = &request.liquidation;
        let pool = expected.debt_pool_id;
        let start = entry.created_at.saturating_sub(120).max(0) as u64;
        let end = expiry.saturating_add(120);
        let read_window = || history(self.agent.as_ref(), self.lending_canister, start, end);
        let window = read_window().await.map_err(anyhow::Error::msg)?;
        let mut matches = window.records.iter().filter(|event| {
            event.timestamp <= end
                && matches!(&event.event_type,ProtocolEventType::LiquidationExecuted {request,..}
                if request.borrower == expected.borrower && request.debt_pool_id == pool)
        });
        if let Some(record) = matches.next() {
            if matches.next().is_some() {
                return Ok(Resolution::Open);
            }
            let event = u128::try_from(&record.id.0)?;
            self.reconcile_supply_intent(id, SupplyIntentDecision::Landed { event })
                .await?;
            return Ok(Resolution::Recovered);
        }
        if window.could_mask(profile, pool)
            || entry.liquidation_id.is_some()
            || (expected.collateral_share_receiver == Some(profile) && expected.collateral_pool_id == pool)
        {
            return Ok(Resolution::Open);
        }
        let Some(checkpoint) = self.store.supply_read_checkpoint(id).await? else {
            return Ok(Resolution::Open);
        };
        let ledger = ledger_of(&request.debt_asset).map_err(anyhow::Error::msg)?;
        let position = read_share_position(self.agent.as_ref(), self.lending_canister, profile, pool, ledger, true)
            .await
            .map_err(anyhow::Error::msg)?;
        if position.shares != checkpoint.0 {
            return Ok(Resolution::Open);
        }
        let after = read_window().await.map_err(anyhow::Error::msg)?;
        if after.could_mask(profile, pool)
            || after.records != window.records
            || self.store.supply_read_checkpoint(id).await?.as_ref() != Some(&checkpoint)
        {
            return Ok(Resolution::Open);
        }
        self.store
            .mark_failed(
                id,
                None,
                None,
                "expired supply call with unchanged verified shares and no incoming credit",
            )
            .await?;
        Ok(Resolution::Failed)
    }

    async fn finish_supply_intent(
        &self,
        entry: &LiquidationIntentRecord,
        request: ExecutorRequest,
        profile: Principal,
        result: SupplyFundedLiquidationResult,
    ) -> Result<Resolution> {
        let liquidation = accepted_supply_liquidation(result, profile, &request.liquidation.debt_amount)?;
        let id = liquidation.id.to_string();
        ensure!(
            entry.liquidation_id.as_ref().is_none_or(|saved| saved == &id),
            "supply reply conflicts with the saved liquidation ID"
        );
        let receipt = ExecutionReceipt::from_result(request, liquidation);
        if let Err(error) = self.store.mark_accepted(&entry.intent_id, &id, &receipt).await {
            // Retain the certified result before the ingress reply can be discarded.
            if entry.receipt_json.is_none()
                && let Err(journal_error) = self
                    .store
                    .mark_ambiguous(&entry.intent_id, &error.to_string(), Some(receipt))
                    .await
            {
                warn!(
                    intent_id = %entry.intent_id,
                    liq_id = %id,
                    "[recovery] could not retain the accepted supply receipt: {journal_error}"
                );
            }
            return Err(error).context("save recovered supply liquidation");
        }
        let details = format!("Recovered the accepted supply-funded liquidation {id} and saved its execution row.");
        info!(event = "liquidation_recovered", intent_id = %entry.intent_id, liq_id = %id, "{details}");
        self.watchdog
            .notify(WatchdogEvent::Lifecycle {
                state: "interrupted liquidation recovered".into(),
                details,
            })
            .await;
        Ok(Resolution::Recovered)
    }
}

/// Reuses a saved acceptance after an execution row write failed.
fn saved_supply_result(
    entry: &LiquidationIntentRecord,
    request: &ExecutorRequest,
) -> Result<Option<SupplyFundedLiquidationResult>> {
    let Some(json) = &entry.receipt_json else {
        return Ok(None);
    };
    let receipt: ExecutionReceipt = serde_json::from_str(json).context("decode saved supply liquidation receipt")?;
    let liquidation = receipt
        .liquidation_result
        .context("saved supply receipt has no liquidation")?;
    ensure!(
        receipt.request.funding == request.funding
            && receipt.request.liquidation == request.liquidation
            && receipt.request.min_collateral_amount == request.min_collateral_amount
            && entry
                .liquidation_id
                .as_ref()
                .is_some_and(|id| id == &liquidation.id.to_string()),
        "saved supply receipt does not match the journaled liquidation"
    );
    let funding = liquidation
        .supply_funding
        .clone()
        .context("saved supply receipt has no funding details")?;
    Ok(Some(SupplyFundedLiquidationResult { liquidation, funding }))
}
