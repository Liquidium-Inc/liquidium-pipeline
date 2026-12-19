//! Encodes calls to the Lending canister.
use std::time::{Duration, UNIX_EPOCH};

use candid::{Decode, Encode, Nat, Principal};
use ic_agent::{
    Agent,
    agent::{EnvelopeContent, signed::SignedUpdate},
};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_core::types::{
    lending_bindings::ProtocolError,
    protocol_types::{
        LendingSignature, LiquidationResult, LiquidationStatus, SignedLiquidateFromSupplyRequest,
        SupplyFundedLiquidationResult,
    },
};

use crate::pipeline_agent::PipelineAgent;

const SUPPLY_LIQUIDATION_METHOD: &str = "liquidate_from_supply";

/// Returns the lending profile linked to the account's canonical address.
pub async fn get_wallet_profile<A: PipelineAgent>(
    agent: &A,
    lending: &Principal,
    account: Account,
) -> Result<Option<Principal>, String> {
    let args = Encode!(&account.to_string()).map_err(|error| error.to_string())?;
    agent.call_query(lending, "get_wallet_profile", args).await
}

/// Returns whether Lending is in emergency pause.
pub async fn get_emergency_pause<A: PipelineAgent>(agent: &A, lending: &Principal) -> Result<bool, String> {
    let args = Encode!().map_err(|error| error.to_string())?;
    agent.call_query(lending, "get_emergency_pause", args).await
}

/// Returns the principals on Lending's liquidator allowlist.
pub async fn get_liquidators<A: PipelineAgent>(agent: &A, lending: &Principal) -> Result<Vec<Principal>, String> {
    let args = Encode!().map_err(|error| error.to_string())?;
    agent.call_query(lending, "get_liquidators", args).await
}

/// Signs the exact supply update locally so it can be saved before submission.
pub fn sign_supply_liquidation(
    agent: &Agent,
    lending: Principal,
    authorization: &SignedLiquidateFromSupplyRequest,
) -> Result<SignedUpdate, String> {
    let LendingSignature::IcpCaller(auth) = &authorization.signature_info;
    let issuer = agent.get_principal()?;
    if issuer != auth.principal || issuer == Principal::anonymous() {
        return Err("supply authorization does not match the signing agent".into());
    }
    let args = Encode!(&authorization.data.funding_profile, authorization).map_err(|error| error.to_string())?;
    let expiry = UNIX_EPOCH
        .checked_add(Duration::from_secs(authorization.data.expiry_timestamp))
        .ok_or("supply ingress expiry is out of range")?;
    agent
        .update(&lending, SUPPLY_LIQUIDATION_METHOD)
        .with_arg(args)
        .expire_at(expiry)
        .sign()
        .map_err(|error| error.to_string())
}

#[derive(Debug, thiserror::Error)]
pub enum SavedSupplyIngressError {
    #[error("saved ingress targets a different canister or method")]
    Destination,
    #[error("saved ingress request ID does not match its contents")]
    RequestId,
    #[error("could not decode the saved supply authorization: {0}")]
    Decode(#[from] candid::Error),
    #[error("saved ingress and supply authorization disagree on the profile, sender, or expiry")]
    Authorization,
}

/// Returns the authorization bound to the saved ingress request ID and Lending canister.
pub fn saved_supply_authorization(
    lending: Principal,
    update: &SignedUpdate,
) -> Result<SignedLiquidateFromSupplyRequest, SavedSupplyIngressError> {
    if update.canister_id != lending
        || update.effective_canister_id != lending
        || update.method_name != SUPPLY_LIQUIDATION_METHOD
    {
        return Err(SavedSupplyIngressError::Destination);
    }
    let content = EnvelopeContent::Call {
        nonce: update.nonce.clone(),
        ingress_expiry: update.ingress_expiry,
        sender: update.sender,
        canister_id: update.canister_id,
        method_name: update.method_name.clone(),
        arg: update.arg.clone(),
    };
    if content.to_request_id() != update.request_id {
        return Err(SavedSupplyIngressError::RequestId);
    }
    let (profile, authorization) = Decode!(&update.arg, Principal, SignedLiquidateFromSupplyRequest)?;
    let LendingSignature::IcpCaller(signer) = &authorization.signature_info;
    if profile != authorization.data.funding_profile
        || signer.principal != update.sender
        || update.sender == Principal::anonymous()
        || authorization.data.expiry_timestamp.checked_mul(1_000_000_000) != Some(update.ingress_expiry)
    {
        return Err(SavedSupplyIngressError::Authorization);
    }
    Ok(authorization)
}

/// Decodes the detailed supply result or the canister's typed refusal.
pub fn decode_supply_liquidation(reply: &[u8]) -> candid::Result<Result<SupplyFundedLiquidationResult, ProtocolError>> {
    Decode!(reply, Result<SupplyFundedLiquidationResult, ProtocolError>)
}

#[derive(Debug, thiserror::Error)]
#[error("inconsistent supply liquidation reply")]
pub struct InvalidSupplyLiquidationResult;

/// Validates the repayment and funding details and puts the funding metadata into the liquidation.
pub fn accepted_supply_liquidation(
    result: SupplyFundedLiquidationResult,
    funding_profile: Principal,
    offered_repayment: &Nat,
) -> Result<LiquidationResult, InvalidSupplyLiquidationResult> {
    let SupplyFundedLiquidationResult {
        mut liquidation,
        funding,
    } = result;
    if funding.funding_profile != funding_profile
        || funding.burned_supply_shares == 0u8
        || liquidation.amounts.debt_repaid == 0u8
        || &liquidation.amounts.debt_repaid > offered_repayment
        || matches!(liquidation.status, LiquidationStatus::FailedLiquidation(_))
        || liquidation
            .supply_funding
            .as_ref()
            .is_some_and(|saved| saved != &funding)
    {
        return Err(InvalidSupplyLiquidationResult);
    }
    liquidation.supply_funding = Some(funding);
    Ok(liquidation)
}
