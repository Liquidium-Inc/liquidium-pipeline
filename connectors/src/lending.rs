//! Queries the Lending canister for wallet links and liquidation permissions.
use candid::{Encode, Principal};
use icrc_ledger_types::icrc1::account::Account;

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
