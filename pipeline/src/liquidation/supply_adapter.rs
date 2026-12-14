//! Reads the pools available for supply management.
use candid::{Encode, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::{LendingInflowSubaccount, LendingSupplyPool};

pub async fn list_supply_pools<A: PipelineAgent>(
    agent: &A,
    lending: Principal,
) -> Result<Vec<LendingSupplyPool>, String> {
    agent
        .call_query(&lending, "list_pools", Encode!().map_err(|e| e.to_string())?)
        .await
}

/// Sweeps an already funded pool subaccount without sending another deposit.
pub async fn check_deposit<A: PipelineAgent>(agent: &A, pool: Principal, subaccount: Vec<u8>) -> Result<(), String> {
    use liquidium_pipeline_core::types::protocol_types::LendingPoolError;
    agent
        .call_update::<Result<(), LendingPoolError>>(
            &pool,
            "check_subaccount",
            Encode!(&subaccount).map_err(|e| e.to_string())?,
        )
        .await?
        .map_err(|error| format!("pool credit check refused: {error:?}"))
}

/// Returns the profile's deposit subaccount only when the pool supplies all 32 bytes.
pub async fn deposit_subaccount<A: PipelineAgent>(
    agent: &A,
    profile: Principal,
    pool: Principal,
) -> Result<[u8; 32], String> {
    let subaccount: Vec<u8> = agent
        .call_query(
            &pool,
            "get_inflow_subaccount",
            Encode!(&LendingInflowSubaccount::Deposit(profile)).map_err(|error| error.to_string())?,
        )
        .await?;
    subaccount
        .try_into()
        .map_err(|_| "pool returned an invalid deposit subaccount".into())
}
