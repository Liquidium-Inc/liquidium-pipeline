//! Sends a withdrawal once and recovers its certified reply by request ID.
use super::{CLOCK_MARGIN_SECS, SupplyOperations};
use crate::{
    liquidation::{
        lending_history::history,
        share_position_adapter::{
            WithdrawAccepted, WithdrawFailure, decode_withdrawal, ledger_of, read_share_position, withdrawal_args,
        },
        supply_reservations::SupplyPositionKey,
    },
    persistance::sqlite::SqliteWalStore,
};
use candid::{Nat, Principal};
use ic_agent::agent::{RequestStatusResponse, signed::SignedUpdate};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::{
    tokens::chain_token::ChainToken,
    types::lending_bindings::{AccountType, OutflowType, ProtocolEventType},
};

impl SupplyOperations {
    pub(super) fn sign_withdrawal(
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
        self.ctx
            .agent
            .update(&config.lending_canister, "withdraw")
            .with_arg(args)
            .sign()
            .map_err(|error| error.to_string())
    }

    /// Records a watcher attempt before the holding enters its submitting phase.
    pub(crate) fn sign_holding_withdrawal(
        &self,
        profile: Principal,
        pool: Principal,
        amount: Nat,
        destination: Principal,
        expiry: u64,
    ) -> Result<SignedUpdate, String> {
        let update = self.sign_withdrawal(profile, pool, amount, destination, expiry)?;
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

    pub(crate) async fn recover_withdrawal(
        &self,
        attempt: WithdrawalAttempt<'_>,
    ) -> Result<Option<Result<WithdrawAccepted, WithdrawFailure>>, String> {
        attempt
            .recover(self.ctx.agent.as_ref(), self.ctx.config.lending_canister, &self.wal)
            .await
    }
}

pub(crate) struct WithdrawalAttempt<'a> {
    pub id: &'a ic_agent::RequestId,
    pub key: SupplyPositionKey,
    pub destination: Principal,
    pub amount: &'a Nat,
    pub shares_before: Option<&'a Nat>,
    pub token: Option<&'a ChainToken>,
    pub expiry: Option<u64>,
}

impl WithdrawalAttempt<'_> {
    /// Recovers a signed withdrawal without ever sending it again.
    pub(super) async fn recover<A: PipelineAgent>(
        &self,
        agent: &A,
        lending: Principal,
        wal: &SqliteWalStore,
    ) -> Result<Option<Result<WithdrawAccepted, WithdrawFailure>>, String> {
        match agent.read_ingress_status(lending, self.id).await {
            Ok(RequestStatusResponse::Replied(reply)) => match decode_withdrawal(&reply.arg) {
                Err(WithdrawFailure::Ambiguous(_)) => {}
                result => return Ok(Some(result)),
            },
            Ok(RequestStatusResponse::Processing | RequestStatusResponse::Received) => return Ok(None),
            Ok(RequestStatusResponse::Rejected(rejection)) => {
                return Ok(Some(Err(WithdrawFailure::NotExecuted(rejection.reject_message))));
            }
            _ => {}
        }
        let Some(expiry) = self.expiry else { return Ok(None) };
        let end = expiry.saturating_add(CLOCK_MARGIN_SECS as u64);
        if crate::utils::now_ts() as u64 <= end {
            return Ok(None);
        }

        let start = expiry.saturating_sub(
            (crate::liquidation::share_position_adapter::WITHDRAW_EXPIRY_SECS + CLOCK_MARGIN_SECS) as u64,
        );
        let window = history(agent, lending, start, end).await?;
        if !window.covers_withdrawal() {
            return Ok(None);
        }
        let SupplyPositionKey { profile, pool } = self.key;
        let mut matched = None;
        for event in &window.records {
            if event.user != profile || !(start..=end).contains(&event.timestamp) {
                continue;
            }
            let ProtocolEventType::WithdrawalConfirmed { pool: target, details } = &event.event_type else {
                continue;
            };
            if *target != pool
                || details.outflow_type != OutflowType::Withdraw
                || details.receiver != AccountType::Native(self.destination)
            {
                continue;
            }
            if details.amount != *self.amount
                || matched.is_some()
                || !wal
                    .unique_withdrawal(self.id, self.key, self.destination, event.timestamp)
                    .map_err(|e| e.to_string())?
            {
                return Ok(None);
            }
            matched = Some(WithdrawAccepted {
                amount: details.amount.clone(),
                outflow_id: details.id.clone(),
            });
        }
        if let Some(accepted) = matched {
            return Ok(Some(Ok(accepted)));
        }
        if window.complete {
            return Ok(Some(Err(WithdrawFailure::NotExecuted(
                "complete Lending window contains no withdrawal".into(),
            ))));
        }
        if window.could_mask(profile, pool) {
            return Ok(None);
        }

        // Releases a quiet position only when its journal and Lending history stayed unchanged.
        let (Some(token), Some(shares_before)) = (self.token, self.shares_before) else {
            return Ok(None);
        };
        let revision = || wal.supply_revision(self.key).map_err(|e| e.to_string());
        let before = revision()?;
        let position = read_share_position(agent, lending, profile, pool, ledger_of(token)?, true).await?;
        if position.shares != *shares_before || !window.unchanged_tip(agent, lending).await? || revision()? != before {
            return Ok(None);
        }
        Ok(Some(Err(WithdrawFailure::NotExecuted(
            "expired withdrawal with unchanged shares and no incoming credit".into(),
        ))))
    }
}
