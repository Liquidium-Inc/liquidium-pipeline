//! Records a manual withdrawal once Lending confirms the debit.
use super::prepare::{PreparationError, requested_amount};
use super::{SupplyError, SupplyOperation, SupplyOperations, SupplyPhase};
use crate::liquidation::share_position_adapter::{
    PayoutQuery, SharePositions, WITHDRAW_EXPIRY_SECS, WithdrawFailure, ledger_of,
};
use crate::utils::now_ts;
use candid::{Nat, Principal};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;

enum PayoutLookup {
    Recent,
    OperatorVerifiedBlock(u64),
}

impl SupplyOperations {
    /// Saves the withdrawal intent before sending its one signed request to the pool.
    pub(super) async fn prepare_withdrawal(
        &self,
        operation: &mut SupplyOperation,
        token: ChainToken,
        profile: Principal,
    ) -> Result<(), PreparationError> {
        let pool = operation.request.pool;
        let key = crate::liquidation::supply_reservations::SupplyPositionKey { profile, pool };
        let ledger = ledger_of(&token)?;
        let before = self.wal.position_checkpoint(key).map_err(|e| e.to_string())?;
        let position = self.positions.confirmed_position(profile, pool, ledger).await?;
        let capacity = self
            .wal
            .withdrawal_capacity(&before, &position)
            .map_err(|error| error.to_string())?;
        let index = position
            .normalized_lending_index()
            .ok_or("missing lending index".to_string())?;
        let free = capacity.available_shares().clone() * index / liquidium_pipeline_core::ray_math::RAY;
        let amount = requested_amount(token.clone(), &operation.request.amount, free)?.value;
        let claim = capacity
            .shares_for_offer(&amount)
            .map_err(|e| PreparationError::Rejected(e.to_string()))?;
        // Checks liquidity here because this request redeems shares for actual tokens.
        if amount <= token.fee()
            || amount > position.native
            || amount > self.positions.available_liquidity(pool).await?
        {
            return Err(PreparationError::Rejected(
                "amount exceeds position/liquidity or does not cover payout fees".into(),
            ));
        }
        let expiry = (now_ts() + WITHDRAW_EXPIRY_SECS) as u64;
        let update = self.sign_withdrawal(profile, pool, amount.clone(), operation.owner, expiry)?;
        let mut pending = operation.clone();
        pending.withdrawal_claim = Some((profile, claim));
        pending.withdrawal_ingress = Some(update.request_id);
        pending.restart_review();
        pending.phase = SupplyPhase::Withdrawing {
            profile,
            shares_before: Some(position.shares),
            amount,
            expiry,
            after_index: 0,
        };
        // Keeps the original request queued if another claim used the available shares.
        self.wal.save_withdrawal(&pending, &before).map_err(|e| e.to_string())?;
        *operation = pending;
        Self::apply_withdrawal(operation, self.send_withdrawal(&update).await);
        Ok(())
    }

    pub(super) fn apply_withdrawal(
        operation: &mut SupplyOperation,
        result: Result<crate::liquidation::share_position_adapter::WithdrawAccepted, WithdrawFailure>,
    ) {
        match result {
            Ok(accepted) => {
                let (SupplyPhase::Withdrawing { amount, .. }, Some(token)) =
                    (operation.effective_phase(), &operation.token)
                else {
                    operation.note = Some("missing signed withdrawal details".into());
                    return;
                };
                if accepted.amount == 0u8 || accepted.amount > *amount || accepted.outflow_id.trim().is_empty() {
                    operation.note = Some("withdrawal conflicts with the signed amount or lacks an outflow".into());
                    return;
                }
                match crate::persistance::AcceptedWithdrawal::new(
                    &accepted,
                    token,
                    operation.request.pool,
                    operation.owner,
                    now_ts(),
                ) {
                    Ok(withdrawal) => {
                        operation.restart_review();
                        operation.note = None;
                        operation.phase = SupplyPhase::Accepted { withdrawal };
                    }
                    Err(reason) => operation.note = Some(reason),
                }
            }
            Err(WithdrawFailure::Refused(error)) => {
                operation.phase = SupplyPhase::Rejected {
                    reason: format!("pool refused: {error:?}"),
                }
            }
            Err(WithdrawFailure::NotExecuted(reason)) => operation.phase = SupplyPhase::Rejected { reason },
            // Keeps the saved intent pending when the pool may already have executed it.
            Err(WithdrawFailure::Ambiguous(reason)) => operation.note = Some(reason),
        }
    }

    /// Reads the outcome of an existing withdrawal without submitting it again.
    pub(super) async fn step_withdrawal(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        match operation.phase.clone() {
            SupplyPhase::Withdrawing {
                profile,
                shares_before,
                amount,
                expiry,
                ..
            } => {
                if let Some(id) = &operation.withdrawal_ingress {
                    let result = self
                        .recover_withdrawal(super::WithdrawalAttempt {
                            id,
                            key: crate::liquidation::supply_reservations::SupplyPositionKey {
                                profile,
                                pool: operation.request.pool,
                            },
                            destination: operation.owner,
                            amount: &amount,
                            shares_before: shares_before.as_ref(),
                            token: operation.token.as_ref(),
                            expiry: Some(expiry),
                        })
                        .await?;
                    if let Some(result) = result {
                        Self::apply_withdrawal(operation, result);
                    }
                }
                operation.review_expired_withdrawal(now_ts());
                Ok(())
            }
            SupplyPhase::AwaitingPayout {
                amount,
                outflow_id,
                after_index,
            } => {
                self.check_withdrawal_payout(operation, amount, outflow_id, after_index)
                    .await
            }
            _ => Ok(()),
        }
    }

    /// Completes an accepted withdrawal only after matching its payout to Main.
    async fn check_withdrawal_payout(
        &self,
        operation: &mut SupplyOperation,
        amount: Nat,
        outflow_id: String,
        after_index: u64,
    ) -> Result<(), String> {
        let recorded = self
            .record_payout(operation, &amount, &outflow_id, after_index, PayoutLookup::Recent)
            .await?;
        if !recorded && operation.review_due() {
            operation.park("withdrawal accepted but payout not found; resolve with its ledger block");
        }
        Ok(())
    }

    /// Checks the ledger block an operator identified as this withdrawal's payout.
    pub(super) async fn confirm_payout_block(
        &self,
        operation: &mut SupplyOperation,
        amount: &Nat,
        outflow_id: &str,
        after_index: u64,
        receipt: &str,
    ) -> Result<(), SupplyError> {
        let block = super::ledger_block(receipt)?;
        if self
            .record_payout(
                operation,
                amount,
                outflow_id,
                after_index,
                PayoutLookup::OperatorVerifiedBlock(block),
            )
            .await
            .map_err(SupplyError::Unavailable)?
        {
            return Ok(());
        }
        Err(SupplyError::Invalid(
            "ledger block does not match the saved withdrawal payout".into(),
        ))
    }

    async fn record_payout(
        &self,
        operation: &mut SupplyOperation,
        amount: &Nat,
        outflow_id: &str,
        after_index: u64,
        lookup: PayoutLookup,
    ) -> Result<bool, String> {
        let Some(token @ ChainToken::Icp { .. }) = &operation.token else {
            return Err("missing withdrawal ledger".into());
        };
        let query = PayoutQuery::for_withdrawal(
            token.clone(),
            operation.request.pool,
            operation.owner,
            outflow_id.to_owned(),
            after_index,
            amount,
        );
        let block = match lookup {
            PayoutLookup::Recent => None,
            PayoutLookup::OperatorVerifiedBlock(block) => Some(block),
        };
        if !self.settle_withdrawal(&query, block).await? {
            return Ok(false);
        }
        *operation = self
            .wal
            .supply_operation(&operation.request.id)
            .map_err(|error| error.to_string())?
            .ok_or("missing settled operation")?;
        Ok(true)
    }
}
