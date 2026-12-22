//! Read-only queries to the lending canister about one liquidation.
use candid::{Encode, Principal};
use liquidium_pipeline_connectors::{
    lending::{InvalidSupplyLiquidationResult, accepted_supply_liquidation},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::{
    lending_bindings::ProtocolError as SupplyProtocolError,
    protocol_types::{
        LiquidationInflowRecord, LiquidationResult, LiquidationStatus, ProtocolError, SupplyFundedLiquidationResult,
        TransferStatus, TxStatus,
    },
};

use super::{
    collateral_payout_utils::{CollateralPayoutError, classify_collateral_payout},
    funding_policy::SelectedFunding,
};
use crate::{executors::executor::ExecutorRequest, stages::executor::ExecutionReceipt};

#[derive(Debug, thiserror::Error)]
pub(crate) enum LiquidationRefreshError {
    #[error("receipt has no liquidation result")]
    MissingResult,
    #[error("{0}")]
    WalletLookup(String),
    #[error("Lending refused the supply liquidation lookup: {0:?}")]
    SupplyLookupRefused(Box<SupplyProtocolError>),
    #[error("supply lookup failed: {supply}. Ordinary liquidation lookup failed: {ordinary}")]
    SupplyLookup { supply: String, ordinary: String },
    #[error("ordinary liquidation lookup and saved receipt have no supply funding details")]
    MissingFunding,
    #[error(transparent)]
    InvalidSupplyResult(#[from] InvalidSupplyLiquidationResult),
    #[error("payout status disagrees with the accepted receipt for liquidation {0}")]
    InconsistentResult(u128),
    #[error(transparent)]
    InvalidPayout(#[from] CollateralPayoutError),
}

/// Refreshes the receipt using the lookup for its funding source and returns whether it changed.
pub(crate) async fn refresh_liquidation_receipt<A: PipelineAgent>(
    agent: &A,
    lending_canister: &Principal,
    receipt: &mut ExecutionReceipt,
) -> Result<bool, LiquidationRefreshError> {
    let current = receipt
        .liquidation_result
        .as_ref()
        .ok_or(LiquidationRefreshError::MissingResult)?;
    let fresh = match receipt.request.funding {
        SelectedFunding::Wallet => {
            let fresh = get_liquidation(agent, lending_canister, current.id)
                .await
                .map_err(LiquidationRefreshError::WalletLookup)?;
            validate_refresh(&receipt.request, current, &fresh)?;
            fresh
        }
        SelectedFunding::Supply { profile } => {
            supply_payout_view(agent, lending_canister, current, &receipt.request, profile).await?
        }
    };
    Ok(receipt.apply_pool_view(fresh))
}

/// Updates the payout status of a confirmed supply repayment while keeping its accepted amounts.
async fn supply_payout_view<A: PipelineAgent>(
    agent: &A,
    lending_canister: &Principal,
    current: &LiquidationResult,
    request: &ExecutorRequest,
    profile: Principal,
) -> Result<LiquidationResult, LiquidationRefreshError> {
    let result = match get_supply_funded_liquidation(agent, lending_canister, current.id).await {
        Ok(Ok(result)) => result,
        Ok(Err(refusal)) => return Err(LiquidationRefreshError::SupplyLookupRefused(Box::new(refusal))),
        Err(supply) => {
            let liquidation = get_liquidation(agent, lending_canister, current.id)
                .await
                .map_err(|ordinary| LiquidationRefreshError::SupplyLookup { supply, ordinary })?;
            let funding = liquidation
                .supply_funding
                .as_ref()
                .or(current.supply_funding.as_ref())
                .cloned()
                .ok_or(LiquidationRefreshError::MissingFunding)?;
            SupplyFundedLiquidationResult { liquidation, funding }
        }
    };
    let fresh = accepted_supply_liquidation(result, profile, &request.liquidation.debt_amount)?;
    validate_refresh(request, current, &fresh)?;
    Ok(LiquidationResult {
        status: fresh.status,
        collateral_tx: fresh.collateral_tx,
        supply_funding: fresh.supply_funding,
        ..current.clone()
    })
}

/// Allows a missing block to become known while keeping earlier proof of success.
fn transfer_regressed(current: &TxStatus, fresh: &TxStatus) -> bool {
    matches!(current.status, TransferStatus::Success)
        && (!matches!(fresh.status, TransferStatus::Success)
            || (current.tx_id.is_some() && current.tx_id != fresh.tx_id))
}

/// Rejects changes to accepted repayment details and confirmed transfers.
fn validate_refresh(
    request: &ExecutorRequest,
    current: &LiquidationResult,
    fresh: &LiquidationResult,
) -> Result<(), LiquidationRefreshError> {
    classify_collateral_payout(request.liquidation.collateral_share_receiver, fresh)?;
    if fresh.id != current.id
        || matches!(fresh.status, LiquidationStatus::FailedLiquidation(_))
        || fresh.timestamp != current.timestamp
        || fresh.debt_asset != current.debt_asset
        || fresh.collateral_asset != current.collateral_asset
        || fresh.amounts.debt_repaid != current.amounts.debt_repaid
        || fresh.collateral_share_receiver != current.collateral_share_receiver
        || fresh.amounts.collateral_received_as_shares_native != current.amounts.collateral_received_as_shares_native
        || (current.collateral_share_receiver.is_none()
            && fresh.amounts.collateral_received != current.amounts.collateral_received)
        || (request.funding == SelectedFunding::Wallet
            && (fresh.supply_funding.is_some() || transfer_regressed(&current.change_tx, &fresh.change_tx)))
        || current
            .supply_funding
            .as_ref()
            .is_some_and(|saved| Some(saved) != fresh.supply_funding.as_ref())
        || transfer_regressed(&current.collateral_tx, &fresh.collateral_tx)
    {
        return Err(LiquidationRefreshError::InconsistentResult(current.id));
    }

    Ok(())
}

/// Reads the supply-funded liquidation and its funding metadata from Lending.
pub(crate) async fn get_supply_funded_liquidation<A: PipelineAgent>(
    agent: &A,
    lending_canister: &Principal,
    liquidation_id: u128,
) -> Result<Result<SupplyFundedLiquidationResult, SupplyProtocolError>, String> {
    let args = Encode!(&liquidation_id).map_err(|error| error.to_string())?;
    agent
        .call_query::<Result<SupplyFundedLiquidationResult, SupplyProtocolError>>(
            lending_canister,
            "get_supply_funded_liquidation",
            args,
        )
        .await
}

/// The pool's current view of a liquidation, with the status of each transfer.
pub async fn get_liquidation<A: PipelineAgent>(
    agent: &A,
    lending_canister: &Principal,
    liquidation_id: u128,
) -> Result<LiquidationResult, String> {
    let args = Encode!(&liquidation_id).map_err(|e| format!("get_liquidation encode error: {e}"))?;
    agent
        .call_query::<Result<LiquidationResult, ProtocolError>>(lending_canister, "get_liquidation", args)
        .await?
        .map_err(|err| format!("get_liquidation error: {err:?}"))
}

/// What the pool still owes for a liquidation. `None` means it owes nothing.
pub async fn get_liquidation_inflow<A: PipelineAgent>(
    agent: &A,
    lending_canister: &Principal,
    liquidation_id: u128,
) -> Result<Option<LiquidationInflowRecord>, String> {
    let args = Encode!(&liquidation_id).map_err(|e| format!("get_liquidation_inflow encode error: {e}"))?;
    agent
        .call_query::<Option<LiquidationInflowRecord>>(lending_canister, "get_liquidation_inflow", args)
        .await
}
