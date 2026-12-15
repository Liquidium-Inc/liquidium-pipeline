//! Starts a saved withdrawal and waits for its confirmed payout to Main.
use super::prepare::{PreparationError, requested_amount};
use super::{SupplyError, SupplyOperation, SupplyOperations, SupplyPhase, state::WithdrawalPayout};
use crate::liquidation::share_position_adapter::{
    PayoutQuery, SharePosition, SharePositions, WITHDRAW_EXPIRY_SECS, WithdrawFailure, ledger_of,
};
use crate::utils::now_ts;
use candid::{Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{LedgerParty, LedgerTransfer};
use liquidium_pipeline_core::tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount};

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
            amount: amount.clone(),
            expiry,
            after_index,
        };
        // Keeps an uncertain call recoverable with its original amount and expiry.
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
            SupplyPhase::Withdrawing { .. } => {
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
        let Some(token @ ChainToken::Icp { ledger, .. }) = &operation.token else {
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
        let payout = match lookup {
            PayoutLookup::Recent => self.positions.payout_evidence(&query).await?.matched_transfer(),
            PayoutLookup::OperatorVerifiedBlock(block) => {
                let before = block.checked_add(1).ok_or("invalid ledger block index")?;
                let account = Account::from(operation.owner);
                self.history
                    .transfers_before(*ledger, account, Some(before), 1)
                    .await?
                    .into_iter()
                    .find(|transfer| matches_operator_payout(&query, transfer, block))
            }
        };
        let Some(payout) = payout else {
            return Ok(false);
        };
        operation.note = Some(ChainTokenAmount::from_raw(token.clone(), payout.amount).formatted());
        operation.withdrawal_payout = Some(WithdrawalPayout {
            outflow_id: outflow_id.to_owned(),
            memo: payout.memo,
        });
        operation.phase = SupplyPhase::Completed {
            receipt: payout.index.to_string(),
        };
        Ok(true)
    }
}

/// Checks a block the operator attributed to the withdrawal, including recovery transfers with a different memo.
pub(super) fn matches_operator_payout(query: &PayoutQuery, transfer: &LedgerTransfer, index: u64) -> bool {
    transfer.index == index
        && query.matches_bounds(transfer)
        && !matches!(&transfer.from, LedgerParty::Account(sender) if sender.owner != query.pool)
}
