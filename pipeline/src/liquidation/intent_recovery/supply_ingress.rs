use std::time::Duration;

use anyhow::{Context, Result, ensure};
use candid::Principal;
use ic_agent::agent::RequestStatusResponse;
use liquidium_pipeline_connectors::{
    lending::{accepted_supply_liquidation, decode_supply_liquidation, saved_supply_authorization},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::protocol_types::SupplyFundedLiquidationResult;
use tracing::{debug, info, warn};

use super::{IntentRecovery, MAX_ENTRY_AGE_SECS, RecoverySummary, Resolution};
use crate::{
    executors::executor::ExecutorRequest,
    liquidation::funding_policy::SelectedFunding,
    persistance::{LiquidationIntentRecord, LiquidationIntentStore, WalStore},
    stages::executor::ExecutionReceipt,
    utils::now_ts,
    watchdog::WatchdogEvent,
};

const INGRESS_STATUS_TIMEOUT: Duration = Duration::from_secs(5);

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
        let RequestStatusResponse::Replied(reply) = status else {
            // A certified reject can follow a trap after repayment was applied.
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
