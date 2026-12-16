//! Starts a saved withdrawal and waits for its confirmed payout to Main.
use super::prepare::{PreparationError, requested_amount};
use super::{CLOCK_MARGIN_SECS, MAX_PAYOUT_FEES, SupplyOperation, SupplyOperations, SupplyPhase};
use crate::liquidation::share_position_adapter::{
    PayoutQuery, SharePosition, SharePositions, WITHDRAW_EXPIRY_SECS, WithdrawFailure, ledger_of,
};
use crate::utils::now_ts;
use candid::{Nat, Principal};
use liquidium_pipeline_core::tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount};

impl SupplyOperations {
    /// Saves the withdrawal intent before sending its one signed request to the pool.
    pub(super) async fn prepare_withdrawal(
        &self,
        operation: &mut SupplyOperation,
        token: ChainToken,
        profile: Principal,
        position: SharePosition,
    ) -> Result<(), PreparationError> {
        let pool = operation.request.pool;
        let amount = requested_amount(token.clone(), &operation.request.amount, position.native.clone())?.value;
        // Checks liquidity here because this request redeems shares for actual tokens.
        if amount <= token.fee()
            || amount > position.native
            || amount > self.positions.available_liquidity(pool).await?
        {
            return Err(PreparationError::Rejected(
                "amount exceeds position/liquidity or does not cover payout fees".into(),
            ));
        }
        let after_index = self.positions.newest_index(token, operation.owner).await?;
        let expiry = (now_ts() + WITHDRAW_EXPIRY_SECS) as u64;
        operation.phase = SupplyPhase::Withdrawing {
            profile,
            shares_before: position.shares,
            amount: amount.clone(),
            expiry,
            after_index,
        };
        // Keeps an uncertain call recoverable with its original amount, expiry, and share count.
        self.wal.save_supply_operation(operation).map_err(|e| e.to_string())?;
        match self
            .positions
            .withdraw(profile, pool, amount, operation.owner, expiry)
            .await
        {
            Ok(accepted) => {
                operation.phase = SupplyPhase::AwaitingPayout {
                    amount: accepted.amount,
                    outflow_id: accepted.outflow_id,
                    after_index,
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
        Ok(())
    }

    /// Reads the outcome of an existing withdrawal without submitting it again.
    pub(super) async fn step_withdrawal(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        match operation.phase.clone() {
            SupplyPhase::Withdrawing { profile, expiry, .. } => {
                self.check_withdrawal_outcome(operation, profile, expiry).await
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

    /// Reads the position only after the saved withdrawal and clock margin have expired.
    async fn check_withdrawal_outcome(
        &self,
        operation: &mut SupplyOperation,
        profile: Principal,
        expiry: u64,
    ) -> Result<(), String> {
        let pool = operation.request.pool;
        let read_started = now_ts();
        if read_started > expiry as i64 + CLOCK_MARGIN_SECS {
            let token = operation.token.as_ref().ok_or("missing operation token")?;
            let ledger = ledger_of(token)?;
            let position = self.positions.confirmed_position(profile, pool, ledger).await?;
            operation.observe_withdrawal(position.shares, read_started);
        }
        Ok(())
    }

    /// Completes an accepted withdrawal only after matching its payout to Main.
    async fn check_withdrawal_payout(
        &self,
        operation: &mut SupplyOperation,
        amount: Nat,
        outflow_id: String,
        after_index: u64,
    ) -> Result<(), String> {
        let pool = operation.request.pool;
        let token = operation.token.clone().ok_or("missing operation token")?;
        // Allows the pool's payout fees while retaining the accepted amount as the upper bound.
        let fees = token.fee() * Nat::from(MAX_PAYOUT_FEES);
        let min_amount = if amount > fees {
            amount.clone() - fees
        } else {
            Nat::from(1u8)
        };
        if let Some(arrived) = self
            .positions
            .arrived(PayoutQuery {
                token: token.clone(),
                pool,
                destination: operation.owner,
                outflow_id: outflow_id.clone(),
                after_index,
                min_amount,
                max_amount: amount,
            })
            .await?
        {
            operation.note = Some(ChainTokenAmount::from_raw(token, arrived).formatted());
            operation.phase = SupplyPhase::Completed { receipt: outflow_id };
        } else if operation.review_due() {
            operation.park("withdrawal accepted but payout not found; inspect the ledger and recheck");
        }
        Ok(())
    }
}
