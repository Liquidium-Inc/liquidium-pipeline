//! Reads the pools available for supply management.
use candid::{Encode, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::LendingSupplyPool;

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
