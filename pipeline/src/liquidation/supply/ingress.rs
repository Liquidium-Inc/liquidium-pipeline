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
    types::lending_bindings::{AccountType, OutflowType, ProtocolEvent, ProtocolEventType},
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

    /// Checks an operator-supplied ID against Lending for a submission that predates saved request IDs.
    pub(crate) async fn landed_previous_withdrawal(
        &self,
        holding: &crate::persistance::ShareHolding,
        destination: Principal,
        receipt: &str,
    ) -> Result<WithdrawAccepted, String> {
        let Some(crate::persistance::OpenWithdraw::Submitting {
            amount,
            at,
            expiry_timestamp,
            ..
        }) = &holding.open
        else {
            return Err("missing previous submission".into());
        };
        if holding.previous_proceeds.is_none()
            || holding.withdrawal_ingress.is_some()
            || !holding.withdrawals.is_empty()
        {
            return Err("missing withdrawal request ID".into());
        }
        let start = u64::try_from(*at).map_err(|_| "invalid submission time")?;
        let expiry = expiry_timestamp.ok_or("missing signed expiry")?;
        let range = start.saturating_sub(CLOCK_MARGIN_SECS as u64)..=expiry.saturating_add(CLOCK_MARGIN_SECS as u64);
        let window = tokio::time::timeout(
            super::OPERATION_STEP_TIMEOUT,
            history(
                self.ctx.agent.as_ref(),
                self.ctx.config.lending_canister,
                *range.start(),
                *range.end(),
            ),
        )
        .await
        .map_err(|_| "withdrawal verification timed out")??;
        let key = SupplyPositionKey {
            profile: holding.profile,
            pool: holding.pool,
        };
        if !window.covers_call() {
            return Err("incomplete Lending withdrawal history".into());
        }
        previous_outflow(&window.records, range, key, destination, amount, receipt)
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

pub(super) fn outflow_for(
    event: &ProtocolEvent,
    key: SupplyPositionKey,
    destination: Principal,
) -> Option<WithdrawAccepted> {
    let ProtocolEventType::WithdrawalConfirmed { pool, details } = &event.event_type else {
        return None;
    };
    let accepted_at = i64::try_from(event.timestamp).ok()?;
    (event.user == key.profile
        && *pool == key.pool
        && details.outflow_type == OutflowType::Withdraw
        && details.receiver == AccountType::Native(destination))
    .then(|| WithdrawAccepted {
        accepted_at: Some(accepted_at),
        amount: details.amount.clone(),
        outflow_id: details.id.clone(),
    })
}

pub(super) fn previous_outflow(
    events: &[ProtocolEvent],
    range: std::ops::RangeInclusive<u64>,
    key: SupplyPositionKey,
    destination: Principal,
    amount: &Nat,
    receipt: &str,
) -> Result<WithdrawAccepted, String> {
    let mut matching = events
        .iter()
        .filter(|event| range.contains(&event.timestamp))
        .filter_map(|event| outflow_for(event, key, destination))
        .filter(|outflow| outflow.outflow_id == receipt);
    match (matching.next(), matching.next()) {
        (Some(outflow), None) if outflow.amount != 0u8 && outflow.amount <= *amount => Ok(outflow),
        _ => Err("cannot verify the previous withdrawal for this outflow".into()),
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
        if let Some(accepted) = wal.bound_withdrawal(self).map_err(|e| e.to_string())? {
            if receipt.is_some_and(|id| id != accepted.outflow_id) {
                return Err(format!(
                    "withdrawal already matched to Lending outflow {}",
                    accepted.outflow_id
                ));
            }
            return Ok(Some(Ok(accepted)));
        }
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
            if !(start..=end).contains(&event.timestamp) {
                continue;
            }
            let Some(outflow) = outflow_for(event, self.key, self.destination) else {
                continue;
            };
            if receipt.is_some_and(|id| id != outflow.outflow_id) {
                continue;
            }
            match wal
                .withdrawal_attribution(
                    self.id,
                    self.key,
                    self.destination,
                    event.timestamp,
                    &outflow.outflow_id,
                )
                .map_err(|e| e.to_string())?
            {
                WithdrawalAttribution::AssignedElsewhere => continue,
                WithdrawalAttribution::Uncertain => {
                    return self
                        .match_group(wal, agent, lending, &window, receipt)
                        .await
                        .map(|accepted| accepted.map(Ok));
                }
                WithdrawalAttribution::Unique => {}
            }
            let matches_request = match receipt {
                Some(_) => outflow.amount != 0u8 && outflow.amount <= *self.amount,
                None => outflow.amount == *self.amount,
            };
            if !matches_request || matched.is_some() {
                return Ok(None);
            }
            matched = Some(outflow);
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
