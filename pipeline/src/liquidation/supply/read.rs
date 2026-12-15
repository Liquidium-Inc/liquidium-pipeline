use candid::{Nat, Principal};
use std::time::Duration;

use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::LendingSupplyPool;

use crate::liquidation::{
    share_position_adapter::{SharePosition, SharePositions},
    share_profile_adapter::get_share_profile,
};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(15);
const QUERY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SupplyAccountError {
    #[error("supply lookup timed out")]
    Timeout,
    #[error("pool discovery failed: {0}")]
    Pools(String),
    #[error("profile lookup failed: {0}")]
    Profile(String),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SupplyQueryError {
    #[error("lookup timed out")]
    Timeout,
    #[error("{0}")]
    Query(String),
}

/// Holds freshly discovered supply metadata shared by display and funding checks.
#[derive(Debug, Clone)]
pub struct SupplyAccount {
    pub profile: Option<Principal>,
    pub pools: Vec<LendingSupplyPool>,
}

impl SupplyAccount {
    /// Reads a current position with a bounded query, returning zeros when no profile exists.
    pub async fn position(
        &self,
        positions: &dyn SharePositions,
        pool: Principal,
        ledger: Principal,
    ) -> Result<SharePosition, SupplyQueryError> {
        let Some(profile) = self.profile else {
            return Ok(SharePosition {
                ledger,
                native: Nat::from(0u8),
                shares: Nat::from(0u8),
                lending_index: None,
            });
        };
        tokio::time::timeout(QUERY_TIMEOUT, positions.position(profile, pool, ledger))
            .await
            .map_err(|_| SupplyQueryError::Timeout)?
            .map_err(SupplyQueryError::Query)
    }
}

/// Reads the caller's existing linked profile without creating one or changing account state.
pub async fn read_supply_profile<A: PipelineAgent>(
    agent: &A,
    lending: Principal,
    caller: Principal,
) -> Result<Option<Principal>, SupplyQueryError> {
    tokio::time::timeout(QUERY_TIMEOUT, get_share_profile(agent, &lending, caller))
        .await
        .map_err(|_| SupplyQueryError::Timeout)?
        .map_err(|error| SupplyQueryError::Query(error.to_string()))
}

/// Reads fresh pools and profile metadata, leaving position reads available to each consumer's per-pool work.
pub async fn read_supply_account<A: PipelineAgent>(
    agent: &A,
    lending: Principal,
    caller: Principal,
) -> Result<SupplyAccount, SupplyAccountError> {
    tokio::time::timeout(DISCOVERY_TIMEOUT, async {
        let pools = super::list_supply_pools(agent, lending)
            .await
            .map_err(SupplyAccountError::Pools)?;
        let profile = read_supply_profile(agent, lending, caller)
            .await
            .map_err(|error| SupplyAccountError::Profile(error.to_string()))?;
        Ok(SupplyAccount { profile, pools })
    })
    .await
    .map_err(|_| SupplyAccountError::Timeout)?
}
