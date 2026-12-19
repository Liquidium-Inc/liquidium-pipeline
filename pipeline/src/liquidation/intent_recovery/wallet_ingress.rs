//! Verifies a saved wallet call and checks Lending and the debt ledger after expiry.
use super::{IntentRecovery, MAX_ENTRY_AGE_SECS, Resolution, rejected_before_execution};
use crate::{
    executors::executor::ExecutorRequest,
    liquidation::{
        ledger_party_utils::is_default_account, lending_history::history, share_position_adapter::ledger_of,
    },
    persistance::{LiquidationIntentRecord, LiquidationIntentStore, WalStore},
    stages::executor::{ExecutionReceipt, ExecutionStatus},
    utils::now_ts,
};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::lending_bindings::ProtocolEventType;

impl<A: PipelineAgent, D: LiquidationIntentStore + WalStore> IntentRecovery<A, D> {
    /// Checks the original wallet ingress before searching ledger transfers.
    pub(super) async fn wallet_status(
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
        let (status, certified_at) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.agent
                .timed_ingress_status(self.lending_canister, &update.request_id),
        )
        .await??;
        let result = match status {
            RequestStatusResponse::Replied(reply) => {
                candid::decode_one::<Result<LiquidationResult, ProtocolError>>(&reply.arg)?.ok()
            }
            status if rejected_before_execution(&status) => None,
            RequestStatusResponse::Unknown | RequestStatusResponse::Done
                if certified_at > candid::Nat::from(update.ingress_expiry) =>
            {
                return self.expired_wallet(entry, request, update.ingress_expiry).await;
            }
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

    /// Releases an expired wallet offer only when neither Lending nor the synced ledger shows a possible debit.
    async fn expired_wallet(
        &self,
        entry: &LiquidationIntentRecord,
        request: &ExecutorRequest,
        expiry_nanos: u64,
    ) -> anyhow::Result<Resolution> {
        let now = now_ts();
        let start = entry.created_at.saturating_sub(120).max(0) as u64;
        let end = (expiry_nanos / 1_000_000_000).saturating_add(120);
        if now <= 0
            || now as u64 <= end
            || start >= end
            || now.saturating_sub(entry.created_at) > MAX_ENTRY_AGE_SECS
            || entry.liquidation_id.is_some()
            || entry.receipt_json.is_some()
        {
            return Ok(Resolution::Open);
        }
        let window = history(self.agent.as_ref(), self.lending_canister, start, end)
            .await
            .map_err(anyhow::Error::msg)?;
        let offer = &request.liquidation;
        if !window.complete
            || window.records.iter().any(|event| {
                event.timestamp <= end
                    && matches!(&event.event_type, ProtocolEventType::LiquidationExecuted { request, .. }
                        if super::offer_matching::same_offer(request, offer))
            })
        {
            return Ok(Resolution::Open);
        }

        // Checks through the current ledger tip because Lending can pull funds after ingress expiry.
        let ledger = ledger_of(&request.debt_asset).map_err(anyhow::Error::msg)?;
        let transfers = self
            .history
            .verified_transfers_since(ledger, self.liquidator.into(), start.saturating_mul(1_000_000_000))
            .await
            .map_err(anyhow::Error::msg)?;
        if transfers
            .iter()
            .any(|tx| is_default_account(&tx.from, self.liquidator) && tx.amount == offer.debt_amount)
        {
            return Ok(Resolution::Open);
        }
        self.store
            .mark_failed(
                &entry.intent_id,
                None,
                None,
                "expired wallet call with no Lending record or matching Main debit",
            )
            .await?;
        Ok(Resolution::Failed)
    }
}
