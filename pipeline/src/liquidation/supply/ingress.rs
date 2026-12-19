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
    persistance::{sqlite::SqliteWalStore, supply_records::WithdrawalAttribution},
};
use candid::{Nat, Principal};
use ic_agent::agent::{RequestStatusResponse, signed::SignedUpdate};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::{
    tokens::chain_token::ChainToken,
    types::lending_bindings::{AccountType, OutflowType, ProtocolEventType},
};

impl SupplyOperations {
    pub(crate) fn payout_destination(
        &self,
        request: &crate::executors::executor::ExecutorRequest,
    ) -> candid::Principal {
        let config = &self.ctx.config;
        request.share_withdrawal_destination(config.liquidator_principal, config.trader_principal)
    }

    pub(crate) fn sign_withdrawal(
        &self,
        profile: Principal,
        pool: Principal,
        amount: Nat,
        destination: Principal,
        expiry: u64,
    ) -> Result<SignedUpdate, String> {
        let config = &self.ctx.config;
        if ![
            config.liquidator_principal,
            config.trader_principal,
            config.resupply_principal,
        ]
        .contains(&destination)
        {
            return Err("withdrawal destination is not a configured account".into());
        }
        let args = withdrawal_args(config.liquidator_principal, profile, pool, amount, destination, expiry)
            .map_err(|error| format!("cannot encode withdrawal {error:?}"))?;
        self.ctx
            .agent
            .update(&config.lending_canister, "withdraw")
            .with_arg(args)
            .sign()
            .map_err(|error| error.to_string())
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
        if !attempt.matches_scope(self)? {
            return Ok(None);
        }
        attempt
            .recover(self.ctx.agent.as_ref(), self.ctx.config.lending_canister, &self.wal)
            .await
    }

    /// Requires the original request's reply or a unique matching Lending outflow.
    pub(crate) async fn landed_withdrawal(
        &self,
        attempt: WithdrawalAttempt<'_>,
        receipt: &str,
    ) -> Result<WithdrawAccepted, String> {
        if !attempt.matches_scope(self)? {
            return Err("withdrawal scope differs from the signed request".into());
        }
        tokio::time::timeout(
            super::OPERATION_STEP_TIMEOUT,
            attempt.landed(
                self.ctx.agent.as_ref(),
                self.ctx.config.lending_canister,
                &self.wal,
                receipt,
            ),
        )
        .await
        .map_err(|_| "withdrawal verification timed out".to_string())?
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
    fn matches_scope(&self, service: &SupplyOperations) -> Result<bool, String> {
        let Some(expiry) = self.expiry else { return Ok(false) };
        service
            .wal
            .matches_withdrawal(
                self.id,
                self.key,
                self.destination,
                expiry,
                &service.withdrawal_network(),
            )
            .map_err(|e| e.to_string())
    }

    /// Recovers a signed withdrawal without ever sending it again.
    pub(super) async fn recover<A: PipelineAgent>(
        &self,
        agent: &A,
        lending: Principal,
        wal: &SqliteWalStore,
    ) -> Result<Option<Result<WithdrawAccepted, WithdrawFailure>>, String> {
        self.lookup(agent, lending, wal, None).await
    }

    pub(super) async fn landed<A: PipelineAgent>(
        &self,
        agent: &A,
        lending: Principal,
        wal: &SqliteWalStore,
        receipt: &str,
    ) -> Result<WithdrawAccepted, String> {
        match self.lookup(agent, lending, wal, Some(receipt)).await? {
            Some(Ok(accepted))
                if accepted.outflow_id == receipt && accepted.amount != 0u8 && accepted.amount <= *self.amount =>
            {
                Ok(accepted)
            }
            _ => Err("cannot verify the accepted withdrawal for this outflow".into()),
        }
    }

    async fn lookup<A: PipelineAgent>(
        &self,
        agent: &A,
        lending: Principal,
        wal: &SqliteWalStore,
        receipt: Option<&str>,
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

        let start = expiry.saturating_sub(super::WITHDRAW_LOOKBACK_SECS as u64);
        let window = history(agent, lending, start, end).await?;
        if !window.covers_call() {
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
                || receipt.is_some_and(|id| id != details.id)
            {
                continue;
            }
            match wal
                .withdrawal_attribution(self.id, self.key, self.destination, event.timestamp, &details.id)
                .map_err(|e| e.to_string())?
            {
                WithdrawalAttribution::AssignedElsewhere => continue,
                WithdrawalAttribution::Uncertain => return Ok(None),
                WithdrawalAttribution::Unique => {}
            }
            let matches_request = match receipt {
                Some(_) => details.amount != 0u8 && details.amount <= *self.amount,
                None => details.amount == *self.amount,
            };
            if !matches_request || matched.is_some() {
                return Ok(None);
            }
            matched = Some(WithdrawAccepted {
                accepted_at: Some(i64::try_from(event.timestamp).map_err(|e| e.to_string())?),
                amount: details.amount.clone(),
                outflow_id: details.id.clone(),
            });
        }
        if let Some(accepted) = matched {
            return Ok(Some(Ok(accepted)));
        }
        if receipt.is_some() {
            return Ok(None);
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
