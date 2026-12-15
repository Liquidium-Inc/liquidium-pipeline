use candid::{CandidType, Encode, Nat, Principal};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};

use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::AssetType;

use crate::liquidation::{
    share_position_adapter::{SharePosition, SharePositions},
    supply_adapter::{SupplyAccount, read_supply_account},
};
use crate::persistance::sqlite::SqliteWalStore;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SupplyBlock {
    #[error("the funding caller must be authenticated")]
    AnonymousCaller,
    #[error("the caller has no registered lending profile")]
    ProfileMissing,
    #[error("the caller owns profile {actual}, not pinned profile {expected}")]
    ProfileMismatch { expected: Principal, actual: Principal },
    #[error("the funding profile has outstanding debt")]
    IndebtedProfile,
    #[error("the funding profile is the borrower")]
    SelfLiquidation,
    #[error("the funding pool is not registered")]
    PoolMissing,
    #[error("the debt ledger differs from the funding pool ledger")]
    LedgerMismatch,
    #[error("the pool supply is reserved by another operation")]
    Reserved,
    #[error("the funding position has no supply shares")]
    NoShares,
    #[error("the funding position response has no lending index for debit rounding")]
    MissingLendingIndex,
    #[error("funding eligibility could not be read: {0}")]
    Unavailable(String),
}

#[derive(Debug, Clone)]
pub struct SupplyEligibility {
    pub profile: Result<Principal, SupplyBlock>,
    pub pools: HashMap<Principal, Result<SharePosition, SupplyBlock>>,
}

impl SupplyEligibility {
    /// Returns a snapshot that prevents supply use when authorization cannot be established.
    pub fn blocked(reason: SupplyBlock) -> Self {
        Self {
            profile: Err(reason),
            pools: HashMap::new(),
        }
    }
}

pub trait FundingReservations {
    /// Returns true while held collateral or unresolved supply work owns this pool.
    fn supply_reserved(&self, pool: Principal) -> Result<bool, String>;
}

impl FundingReservations for SqliteWalStore {
    fn supply_reserved(&self, pool: Principal) -> Result<bool, String> {
        let manual = self.supply_pool_busy(pool).map_err(|error| error.to_string())?;
        let liquidation = self
            .liquidation_supply_busy(pool, false)
            .map_err(|error| error.to_string())?;
        Ok(manual || liquidation)
    }
}

#[derive(CandidType, Deserialize)]
pub(super) struct FundingDebtPosition {
    pub debt_scaled: Nat,
}

#[derive(CandidType, Deserialize)]
pub(super) struct FundingProfileStats {
    pub positions: Vec<FundingDebtPosition>,
}

/// Reads existing supply eligibility without registering profiles or changing pool state.
pub async fn read_supply_eligibility<A: PipelineAgent>(
    agent: &A,
    positions: &dyn SharePositions,
    reservations: &impl FundingReservations,
    lending: Principal,
    caller: Principal,
    expected_profile: Option<Principal>,
    debt_pools: &[Principal],
) -> SupplyEligibility {
    match load_supply_eligibility(
        agent,
        positions,
        reservations,
        lending,
        caller,
        expected_profile,
        debt_pools,
    )
    .await
    {
        Ok(snapshot) => snapshot,
        Err(reason) => SupplyEligibility::blocked(reason),
    }
}

async fn load_supply_eligibility<A: PipelineAgent>(
    agent: &A,
    positions: &dyn SharePositions,
    reservations: &impl FundingReservations,
    lending: Principal,
    caller: Principal,
    expected_profile: Option<Principal>,
    debt_pools: &[Principal],
) -> Result<SupplyEligibility, SupplyBlock> {
    if caller == Principal::anonymous() {
        return Err(SupplyBlock::AnonymousCaller);
    }
    let account = read_supply_account(agent, lending, caller)
        .await
        .map_err(|error| SupplyBlock::Unavailable(error.to_string()))?;
    let profile = account.profile.ok_or(SupplyBlock::ProfileMissing)?;
    if let Some(expected) = expected_profile
        && expected != profile
    {
        return Err(SupplyBlock::ProfileMismatch {
            expected,
            actual: profile,
        });
    }
    let args = Encode!(&profile).map_err(|error| SupplyBlock::Unavailable(error.to_string()))?;
    let stats: FundingProfileStats = agent
        .call_query(&lending, "get_profile_stats", args)
        .await
        .map_err(SupplyBlock::Unavailable)?;
    if stats.positions.iter().any(|position| position.debt_scaled != 0u8) {
        return Err(SupplyBlock::IndebtedProfile);
    }
    let mut balances = HashMap::new();
    for pool in debt_pools.iter().copied().collect::<HashSet<_>>() {
        let balance = read_pool_funding(&account, positions, reservations, pool).await;
        balances.insert(pool, balance);
    }
    Ok(SupplyEligibility {
        profile: Ok(profile),
        pools: balances,
    })
}

/// Reads one pool's unreserved supply and validates the shares and index needed for funding.
async fn read_pool_funding(
    account: &SupplyAccount,
    positions: &dyn SharePositions,
    reservations: &impl FundingReservations,
    pool: Principal,
) -> Result<SharePosition, SupplyBlock> {
    let info = account
        .pools
        .iter()
        .find(|info| info.principal == pool)
        .ok_or(SupplyBlock::PoolMissing)?;
    let AssetType::CkAsset(ledger) = info.asset_type else {
        return Err(SupplyBlock::LedgerMismatch);
    };
    if reservations.supply_reserved(pool).map_err(SupplyBlock::Unavailable)? {
        return Err(SupplyBlock::Reserved);
    }
    // Reads supplied balances even when the pool is frozen.
    let position = account
        .position(positions, pool, ledger)
        .await
        .map_err(|error| SupplyBlock::Unavailable(error.to_string()))?;
    if position.shares == 0u8 {
        return Err(SupplyBlock::NoShares);
    }
    position
        .lending_index
        .as_ref()
        .ok_or(SupplyBlock::MissingLendingIndex)?;
    Ok(position)
}
