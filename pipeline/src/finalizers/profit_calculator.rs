//
// Profit calculation abstraction
//

use candid::Nat;
use liquidium_pipeline_core::types::protocol_types::LiquidationResult;

use log::warn;
use num_traits::ToPrimitive;

use crate::{
    executors::executor::ExecutorRequest, liquidation::funding_policy::SelectedFunding, swappers::model::SwapExecution,
};

pub trait ProfitCalculator: Send + Sync {
    fn expected(&self, req: &ExecutorRequest, liq: Option<&LiquidationResult>) -> i128;
    fn realized(&self, req: &ExecutorRequest, liq: &LiquidationResult, swap: Option<&SwapExecution>) -> i128;
}

// Simple passthrough impl you can replace with real math
#[derive(Default)]
pub struct SimpleProfitCalculator;

impl ProfitCalculator for SimpleProfitCalculator {
    fn expected(&self, req: &ExecutorRequest, _liq: Option<&LiquidationResult>) -> i128 {
        req.expected_profit
    }

    fn realized(&self, req: &ExecutorRequest, liq: &LiquidationResult, swap: Option<&SwapExecution>) -> i128 {
        let mut fee_total = Nat::from(0u8);
        if req.funding == SelectedFunding::Wallet {
            let fee = req.debt_asset.fee();
            fee_total += fee.clone();
            if req.debt_approval_needed {
                fee_total += fee.clone();
            }
            // Adds the loss on change when the pool keeps up to one fee from the refund.
            let change = crate::utils::nat_saturating_sub(&req.liquidation.debt_amount, &liq.amounts.debt_repaid);
            fee_total += change.min(fee);
        }

        let receive_amount = match swap {
            Some(swap) => swap.receive_amount.clone(),
            None => {
                if req.collateral_asset.asset_id() == req.debt_asset.asset_id() {
                    liq.amounts.collateral_received.clone()
                } else {
                    warn!(
                        "Swap not found for cross-asset liquidation; realized receive amount is treated as zero"
                    );
                    Nat::from(0u8)
                }
            }
        };

        // Costs paid from other balances, such as bridge gas, count against
        // the receive amount at the prices the plan used.
        if let Some(side_cost) = swap.and_then(|swap| swap.side_cost_receive.clone()) {
            fee_total += side_cost;
        }

        let recv = receive_amount.0.to_i128();
        let debt = liq.amounts.debt_repaid.clone().0.to_i128();
        // Collateral-side fees, MEXC approval bumps included, came out of the
        // traded amount, so the receive amount already reflects them.
        let fee = fee_total.0.to_i128();

        recv.zip(debt)
            .and_then(|(received, repaid)| received.checked_sub(repaid))
            .and_then(|net| net.checked_sub(fee?))
            .unwrap_or_else(|| {
                warn!("Realized profit or its inputs exceed the i128 range");
                0
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use candid::Principal;
    use liquidium_pipeline_core::{
        tokens::chain_token::ChainToken,
        types::protocol_types::{
            AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, TransferStatus,
            TxStatus,
        },
    };

    fn icp_token(symbol: &str, decimals: u8, fee: u64, ledger: Principal) -> ChainToken {
        ChainToken::Icp {
            ledger,
            symbol: symbol.to_string(),
            decimals,
            fee: Nat::from(fee),
        }
    }

    fn request(debt_asset: ChainToken, collateral_asset: ChainToken) -> ExecutorRequest {
        ExecutorRequest {
            funding: Default::default(),
            liquidation: LiquidationRequest {
                borrower: Principal::anonymous(),
                debt_pool_id: Principal::anonymous(),
                collateral_pool_id: Principal::anonymous(),
                debt_amount: Nat::from(0u8),
                receiver_address: Principal::anonymous(),
                buy_bad_debt: false,
                collateral_share_receiver: None,
            },
            swap_args: None,
            debt_asset,
            collateral_asset,
            expected_profit: 0,
            ref_price: Nat::from(0u8),
            debt_ref_price: Nat::from(0u8),
            ref_price_at: 0,
            debt_approval_needed: false,
            min_collateral_amount: Nat::from(0u8),
        }
    }

    fn liquidation(collateral_received: u64, debt_repaid: u64) -> LiquidationResult {
        LiquidationResult {
            supply_funding: None,
            id: 1,
            amounts: LiquidationAmounts {
                collateral_received: Nat::from(collateral_received),
                debt_repaid: Nat::from(debt_repaid),
                collateral_received_as_shares_native: None,
            },
            collateral_asset: AssetType::Unknown,
            debt_asset: AssetType::Unknown,
            status: LiquidationStatus::Success,
            timestamp: 0,
            change_tx: TxStatus {
                tx_id: None,
                status: TransferStatus::Pending,
            },
            collateral_tx: TxStatus {
                tx_id: None,
                status: TransferStatus::Success,
            },
            collateral_share_receiver: None,
        }
    }

    #[test]
    fn realized_keeps_the_largest_loss_and_handles_underflow() {
        let token = icp_token("ICP", 8, 2, Principal::anonymous());
        let req = request(token.clone(), token);
        let mut liq = liquidation(1, 0);
        liq.amounts.debt_repaid = Nat::from(i128::MAX as u128);
        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, None), i128::MIN);
        liq.amounts.collateral_received = Nat::from(0u8);
        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, None), 0);
    }

    #[test]
    fn realized_uses_net_withdrawal_proceeds_instead_of_the_gross_share_credit() {
        let token = icp_token("ICP", 8, 2, Principal::anonymous());
        let req = request(token.clone(), token);
        let mut liq = liquidation(95, 100);
        liq.collateral_share_receiver = Some(Principal::anonymous());
        liq.amounts.collateral_received_as_shares_native = Some(Nat::from(105u8));
        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, None), -7);
    }

    #[test]
    fn realized_without_swap_same_asset_uses_collateral_as_receive_amount() {
        let ledger = Principal::anonymous();
        let token = icp_token("ckUSDC", 6, 1_000, ledger);
        let req = request(token.clone(), token);
        let liq = liquidation(1_500_000, 1_000_000);

        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, None), 499_000);
    }

    #[test]
    fn realized_without_swap_cross_asset_treats_receive_amount_as_zero() {
        let debt = icp_token("ckUSDC", 6, 1_000, Principal::anonymous());
        let collateral = icp_token("ckETH", 18, 1_000, Principal::management_canister());
        let req = request(debt, collateral);
        let liq = liquidation(1_883_970_359_889_548, 2_248_987);

        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, None), -2_249_987);
    }

    fn swap_receiving(receive_amount: u64) -> SwapExecution {
        let asset = |symbol: &str| icp_token(symbol, 6, 0, Principal::anonymous()).asset_id();
        SwapExecution {
            swap_id: 0,
            request_id: 0,
            status: "completed".to_string(),
            pay_asset: asset("ICP"),
            pay_amount: Nat::from(0u8),
            receive_asset: asset("ckUSDC"),
            receive_amount: Nat::from(receive_amount),
            mid_price: 0.0,
            exec_price: 0.0,
            realized_slippage_bps: 0.0,
            legs: vec![],
            approval_count: None,
            ts: 0,
            side_costs: Vec::new(),
            side_cost_receive: None,
        }
    }

    /// Liquidation 1614 on mainnet: the ledger showed 2.820225 ckUSDC, and the
    /// pipeline reported 2.830225 because it ignored the fee on the returned change.
    #[test]
    fn realized_charges_the_fee_on_the_returned_change() {
        let ledger = Principal::anonymous();
        let mut req = request(
            icp_token("ckUSDC", 6, 10_000, ledger),
            icp_token("ICP", 8, 10_000, ledger),
        );
        req.liquidation.debt_amount = Nat::from(11_629_791u64);
        let liq = liquidation(416_949_805, 5_814_395);

        let realized = SimpleProfitCalculator.realized(&req, &liq, Some(&swap_receiving(8_654_620)));
        assert_eq!(realized, 2_820_225);
    }

    #[test]
    fn realized_charges_one_fee_when_no_change_is_returned() {
        let ledger = Principal::anonymous();
        let mut req = request(
            icp_token("ckUSDC", 6, 10_000, ledger),
            icp_token("ICP", 8, 10_000, ledger),
        );
        req.liquidation.debt_amount = Nat::from(5_814_395u64);
        let liq = liquidation(416_949_805, 5_814_395);

        let realized = SimpleProfitCalculator.realized(&req, &liq, Some(&swap_receiving(8_654_620)));
        assert_eq!(realized, 2_830_225);
    }

    /// The pool keeps a change that is not more than the fee. Thus the loss is the change, not the fee.
    #[test]
    fn realized_charges_only_the_change_when_it_is_below_the_fee() {
        let ledger = Principal::anonymous();
        let mut req = request(
            icp_token("ckUSDC", 6, 10_000, ledger),
            icp_token("ICP", 8, 10_000, ledger),
        );
        // The offer is the repaid debt plus a buffer of 1,000. The buffer is less than the fee of 10,000.
        req.liquidation.debt_amount = Nat::from(5_815_395u64);
        let liq = liquidation(416_949_805, 5_814_395);

        let realized = SimpleProfitCalculator.realized(&req, &liq, Some(&swap_receiving(8_654_620)));
        assert_eq!(realized, 2_829_225);
    }

    /// Audit L19: MEXC approval bumps are paid from the deposit reserve, so the
    /// receive amount already reflects them and profit must not subtract them again.
    #[test]
    fn realized_does_not_charge_mexc_approval_bumps_twice() {
        let debt = icp_token("ckUSDC", 6, 1_000, Principal::anonymous());
        let collateral = icp_token("ckBTC", 8, 10, Principal::management_canister());
        let req = request(debt.clone(), collateral.clone());
        let liq = liquidation(100_000, 1_000_000);
        let swap = SwapExecution {
            swap_id: 0,
            request_id: 0,
            status: "completed".to_string(),
            pay_asset: collateral.asset_id(),
            pay_amount: Nat::from(100_000u64),
            receive_asset: debt.asset_id(),
            receive_amount: Nat::from(1_100_000u64),
            mid_price: 0.0,
            exec_price: 0.0,
            realized_slippage_bps: 0.0,
            legs: vec![],
            approval_count: Some(6),
            ts: 0,
            side_costs: Vec::new(),
            side_cost_receive: None,
        };

        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, Some(&swap)), 99_000);

        // Audit L10: gas paid from the bridge wallet still comes off the profit.
        let swap = SwapExecution {
            side_cost_receive: Some(Nat::from(4_000u64)),
            ..swap
        };
        assert_eq!(SimpleProfitCalculator.realized(&req, &liq, Some(&swap)), 95_000);
    }
}
