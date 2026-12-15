//! Reads the pools available for supply management.
use candid::{Encode, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::tokens::{chain_token::ChainToken, token_registry::TokenRegistry};
use liquidium_pipeline_core::types::protocol_types::{LendingInflowSubaccount, LendingSupplyPool};

#[path = "supply/read.rs"]
mod read;

pub use read::{SupplyAccount, SupplyAccountError, SupplyQueryError, read_supply_account, read_supply_profile};

/// Returns the registered ICP token for a known pool ledger.
pub fn token_for_ledger(registry: &TokenRegistry, ledger: Principal) -> Option<ChainToken> {
    registry
        .tokens
        .values()
        .find(|token| matches!(token, ChainToken::Icp { ledger: token_ledger, .. } if *token_ledger == ledger))
        .cloned()
}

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
