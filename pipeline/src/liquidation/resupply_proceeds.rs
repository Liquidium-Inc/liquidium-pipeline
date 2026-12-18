use candid::Principal;

use crate::{
    finalizers::finalizer::FinalizerResult, persistance::resupply::DebtProceeds, stages::executor::ExecutionReceipt,
};

use super::funding_policy::SelectedFunding;

/// Returns only settled debt tokens attributable to this liquidation and its saved repayment account.
pub(crate) fn confirmed_debt_proceeds(receipt: &ExecutionReceipt, result: &FinalizerResult) -> Option<DebtProceeds> {
    let request = &receipt.request;
    let SelectedFunding::Supply { profile } = request.funding else {
        return None;
    };
    if !result.finalized || result.operator_required || result.unswapped.is_some() {
        return None;
    }
    let liquidation = receipt.liquidation_result.as_ref()?;
    let debt_asset = request.debt_asset.asset_id();
    let (owner, received) = match &result.swap_result {
        Some(swap) if swap.receive_asset == debt_asset => {
            let destination = request.swap_args.as_ref()?.receive_address.as_deref()?;
            (Principal::from_text(destination).ok()?, swap.receive_amount.clone())
        }
        None if request.swap_args.is_none() && request.collateral_asset.asset_id() == debt_asset => (
            request.liquidation.receiver_address,
            liquidation.amounts.collateral_received.clone(),
        ),
        _ => return None,
    };
    if received == 0u8 {
        return None;
    }
    Some(DebtProceeds {
        profile,
        pool: request.liquidation.debt_pool_id,
        owner,
        token: request.debt_asset.clone(),
        received,
    })
}
