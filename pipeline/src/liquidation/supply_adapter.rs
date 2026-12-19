//! Reads the pools available for supply management.
use candid::{Encode, Principal};
use icrc_ledger_types::icrc1::account::Account;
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

pub use check_subaccount as check_deposit;

/// Asks the pool to process a subaccount without assuming a transfer occurred.
pub async fn check_subaccount<A: PipelineAgent>(agent: &A, pool: Principal, subaccount: &[u8]) -> Result<(), String> {
    use liquidium_pipeline_core::types::protocol_types::LendingPoolError;
    agent
        .call_update::<Result<(), LendingPoolError>>(
            &pool,
            "check_subaccount",
            Encode!(&subaccount).map_err(|e| e.to_string())?,
        )
        .await?
        .map_err(|error| format!("pool subaccount check refused: {error:?}"))
}

/// Returns the profile's deposit subaccount only when the pool supplies all 32 bytes.
pub async fn deposit_subaccount<A: PipelineAgent>(
    agent: &A,
    profile: Principal,
    pool: Principal,
) -> Result<[u8; 32], String> {
    let args = deposit_address_args(profile)?;
    let bytes = agent.call_query(&pool, "get_inflow_subaccount", args).await?;
    decode_subaccount(bytes)
}

fn deposit_address_args(profile: Principal) -> Result<Vec<u8>, String> {
    Encode!(&LendingInflowSubaccount::Deposit(profile)).map_err(|error| error.to_string())
}

fn decode_subaccount(bytes: Vec<u8>) -> Result<[u8; 32], String> {
    bytes
        .try_into()
        .map_err(|_| "pool returned an invalid deposit subaccount".into())
}

pub(crate) struct VerifiedDeposit {
    pub pool: Principal,
    pub subaccount: [u8; 32],
    pub pools: Vec<LendingSupplyPool>,
}

impl VerifiedDeposit {
    pub fn account(&self) -> Account {
        Account {
            owner: self.pool,
            subaccount: Some(self.subaccount),
        }
    }
}

/// Verifies the owner and registered ledger before asking the pool for a funding address.
pub(crate) async fn verify_deposit<A: PipelineAgent>(
    agent: &A,
    lending: Principal,
    owner: Principal,
    profile: Principal,
    pool: Principal,
    ledger: Principal,
) -> Result<Option<VerifiedDeposit>, String> {
    use liquidium_pipeline_core::types::protocol_types::AssetType;

    let account = Account::from(owner).to_string();
    let profile_args = Encode!(&account).map_err(|error| error.to_string())?;
    let pool_args = Encode!().map_err(|error| error.to_string())?;
    let (linked, pools) = tokio::try_join!(
        agent.call_update::<Option<Principal>>(&lending, "get_wallet_profile", profile_args),
        agent.call_update::<Vec<LendingSupplyPool>>(&lending, "list_pools", pool_args),
    )?;
    if linked != Some(profile)
        || !pools
            .iter()
            .any(|entry| entry.principal == pool && !entry.frozen && entry.asset_type == AssetType::CkAsset(ledger))
    {
        return Ok(None);
    }
    let bytes = agent
        .call_update(&pool, "get_inflow_subaccount", deposit_address_args(profile)?)
        .await?;
    Ok(Some(VerifiedDeposit {
        pool,
        subaccount: decode_subaccount(bytes)?,
        pools,
    }))
}
