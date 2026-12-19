use std::fmt;

use candid::{Nat, Principal};
use liquidium_pipeline_core::{tokens::chain_token::ChainToken, types::protocol_types::LiquidationRequest};
use serde::{Deserialize, Serialize};

use crate::{liquidation::funding_policy::SelectedFunding, swappers::model::SwapRequest};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutorRequest {
    /// Preserves the selected funding source, treating older saved requests as wallet-funded.
    #[serde(default)]
    pub funding: SelectedFunding,
    // The liquidation request to figure out how much debt we repay
    pub liquidation: LiquidationRequest,
    // If the debt and collaterals assets are the same we don't need to swap
    pub swap_args: Option<SwapRequest>,
    // The debt asset
    pub debt_asset: ChainToken,
    // The debt asset
    pub collateral_asset: ChainToken,
    // The expected profit
    pub expected_profit: i128,
    // Ref price
    #[serde(default)]
    pub ref_price: Nat,
    // Oracle price of the debt/receive asset. Older WAL records default to
    // zero and continue without the venue-level oracle guard.
    #[serde(default)]
    pub debt_ref_price: Nat,
    // Unix seconds when the two prices above were read, on our clock rather than
    // the canister's, so a finalizer can tell how stale they are. Older WAL
    // records default to zero, which reads as "age unknown".
    #[serde(default)]
    pub ref_price_at: i64,
    #[serde(default)]
    pub debt_approval_needed: bool,
    #[serde(default)]
    pub min_collateral_amount: Nat,
}

impl ExecutorRequest {
    /// Sends collateral to Trader for a swap, or directly to the saved repayment account.
    pub(crate) fn share_withdrawal_destination(&self, main: Principal, trader: Principal) -> Principal {
        if self.swap_args.is_some() {
            trader
        } else {
            match self.funding {
                SelectedFunding::Wallet => main,
                SelectedFunding::Supply { .. } => self.liquidation.receiver_address,
            }
        }
    }

    /// Returns the pools where this request can burn or credit supply shares.
    pub(crate) fn supply_change_pools(&self) -> impl Iterator<Item = Principal> {
        let debit = matches!(self.funding, SelectedFunding::Supply { .. }).then_some(self.liquidation.debt_pool_id);
        let credit = self
            .liquidation
            .collateral_share_receiver
            .map(|_| self.liquidation.collateral_pool_id);
        debit.into_iter().chain(credit)
    }
}

impl fmt::Display for ExecutorRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let liquidation = &self.liquidation;
        let collateral_payout = if liquidation.collateral_share_receiver.is_some() {
            "shares"
        } else {
            "underlying"
        };
        write!(
            formatter,
            "borrower={} | debt_pool={} | collateral_pool={} | debt={} | bad_debt={} | min_collateral_amount={} | collateral_payout={} | collateral_share_receiver={:?} | receiver_address={}",
            liquidation.borrower.to_text(),
            liquidation.debt_pool_id.to_text(),
            liquidation.collateral_pool_id.to_text(),
            liquidation.debt_amount,
            liquidation.buy_bad_debt,
            self.min_collateral_amount,
            collateral_payout,
            liquidation.collateral_share_receiver,
            liquidation.receiver_address,
        )
    }
}
