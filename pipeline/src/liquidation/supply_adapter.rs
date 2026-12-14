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
