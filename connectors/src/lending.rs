//! Encodes calls to the Lending canister.
use std::time::{Duration, UNIX_EPOCH};

use candid::{Decode, Encode, Principal};
use ic_agent::{Agent, agent::signed::SignedUpdate};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_core::types::{
    lending_bindings::ProtocolError,
    protocol_types::{LendingSignature, SignedLiquidateFromSupplyRequest, SupplyFundedLiquidationResult},
};

use crate::pipeline_agent::PipelineAgent;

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
        .update(&lending, "liquidate_from_supply")
        .with_arg(args)
        .expire_at(expiry)
        .sign()
        .map_err(|error| error.to_string())
}

/// Decodes the detailed supply result or the canister's typed refusal.
pub fn decode_supply_liquidation(reply: &[u8]) -> candid::Result<Result<SupplyFundedLiquidationResult, ProtocolError>> {
    Decode!(reply, Result<SupplyFundedLiquidationResult, ProtocolError>)
}
