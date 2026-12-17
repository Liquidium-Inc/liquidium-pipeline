//! Sends a withdrawal once and recovers its certified reply by request ID.
use super::SupplyOperations;
use crate::liquidation::share_position_adapter::{WithdrawAccepted, WithdrawFailure, decode_withdrawal, withdrawal_args};
use candid::{Nat, Principal};
use ic_agent::agent::{RequestStatusResponse, signed::SignedUpdate};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

impl SupplyOperations {
    pub(crate) fn sign_withdrawal(
        &self,
        profile: Principal,
        pool: Principal,
        amount: Nat,
        destination: Principal,
        expiry: u64,
    ) -> Result<SignedUpdate, String> {
        let config = &self.ctx.config;
        let args = withdrawal_args(config.liquidator_principal, profile, pool, amount, destination, expiry)
            .map_err(|error| format!("cannot encode withdrawal {error:?}"))?;
        let update = self
            .ctx
            .agent
            .update(&config.lending_canister, "withdraw")
            .with_arg(args)
            .sign()
            .map_err(|error| error.to_string())?;
        self.wal
            .track_withdrawal(update.request_id, profile, pool, destination, expiry)
            .map_err(|error| error.to_string())?;
        Ok(update)
    }

    pub(crate) async fn send_withdrawal(&self, update: &SignedUpdate) -> Result<WithdrawAccepted, WithdrawFailure> {
        let reply = self
            .ctx
            .agent
            .call_signed_update(update)
            .await
            .map_err(WithdrawFailure::Ambiguous)?;
        decode_withdrawal(&reply)
    }

    /// Checks the synchronous withdrawal record after the signed expiry.
    pub(crate) async fn expired_withdrawal(
        &self,
        profile: Principal,
        pool: Principal,
        destination: Principal,
        amount: &Nat,
        id: &ic_agent::RequestId,
        expiry: u64,
    ) -> Result<Option<Result<WithdrawAccepted, WithdrawFailure>>, String> {
        use liquidium_pipeline_core::types::lending_bindings::{AccountType, OutflowType, ProtocolEventType};
        let end = expiry.saturating_add(super::CLOCK_MARGIN_SECS as u64);
        if crate::utils::now_ts() as u64 <= end {
            return Ok(None);
        }
        let key = crate::liquidation::supply_reservations::SupplyPositionKey { profile, pool };
        let start = expiry.saturating_sub(
            (crate::liquidation::share_position_adapter::WITHDRAW_EXPIRY_SECS + super::CLOCK_MARGIN_SECS) as u64,
        );
        let window = crate::liquidation::lending_history::history(
            self.ctx.agent.as_ref(),
            self.ctx.config.lending_canister,
            start,
            end,
        )
        .await?;
        if !window.complete {
            return Ok(None);
        }
        let mut matched = None;
        for event in window.records {
            if event.user != profile || !(start..=end).contains(&event.timestamp) {
                continue;
            }
            let ProtocolEventType::WithdrawalConfirmed { pool: target, details } = event.event_type else {
                continue;
            };
            if target != pool
                || details.outflow_type != OutflowType::Withdraw
                || details.receiver != AccountType::Native(destination)
            {
                continue;
            }
            if details.amount != *amount
                || matched.is_some()
                || !self
                    .wal
                    .unique_withdrawal(id, key, destination, event.timestamp)
                    .map_err(|e| e.to_string())?
            {
                return Ok(None);
            }
            matched = Some(WithdrawAccepted {
                amount: details.amount,
                outflow_id: details.id,
            });
        }
        Ok(Some(matched.ok_or_else(|| {
            WithdrawFailure::NotExecuted("complete Lending window contains no withdrawal".into())
        })))
    }

    pub(crate) async fn withdrawal_status(
        &self,
        id: &ic_agent::RequestId,
    ) -> Option<Result<WithdrawAccepted, WithdrawFailure>> {
        let status = self
            .ctx
            .agent
            .read_ingress_status(self.ctx.config.lending_canister, id)
            .await
            .ok()?;
        match status {
            RequestStatusResponse::Replied(reply) => Some(decode_withdrawal(&reply.arg)),
            // Lending withdraw commits its debit and outflow synchronously.
            RequestStatusResponse::Rejected(rejection) => {
                Some(Err(WithdrawFailure::NotExecuted(rejection.reject_message)))
            }
            _ => None,
        }
    }
}
