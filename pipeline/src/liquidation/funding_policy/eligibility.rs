use candid::{CandidType, Encode, Nat, Principal};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use async_trait::async_trait;
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::AssetType;

use crate::liquidation::{
    share_position_adapter::{SharePosition, SharePositions},
    supply_adapter::{SupplyAccount, read_supply_account},
    supply_reservations::SupplyPositionKey,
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

    fn available_position(
        &self,
        _profile: Principal,
        _pool: Principal,
        position: SharePosition,
    ) -> Result<SharePosition, SupplyBlock> {
        Ok(position)
    }
}

impl FundingReservations for SqliteWalStore {
    fn supply_reserved(&self, _pool: Principal) -> Result<bool, String> {
        Ok(false)
    }

    fn available_position(
        &self,
        profile: Principal,
        pool: Principal,
        position: SharePosition,
    ) -> Result<SharePosition, SupplyBlock> {
        self.funding_position_snapshot(SupplyPositionKey { profile, pool }, position)
            .map_err(|error| SupplyBlock::Unavailable(error.to_string()))
    }
}

#[async_trait]
pub trait SupplyEligibilityReader: Send + Sync {
    async fn read(&self, pools: &[Principal]) -> SupplyEligibility;
    fn wallet_is_reserved(&self, _ledger: Principal) -> Result<bool, String> {
        Ok(false)
    }
}

pub struct LiveSupplyEligibility<A> {
    pub agent: Arc<A>,
    pub positions: Arc<dyn SharePositions>,
    pub reservations: Arc<SqliteWalStore>,
    pub lending: Principal,
    pub caller: Principal,
    pub expected_profile: Option<Principal>,
}

#[async_trait]
impl<A: PipelineAgent> SupplyEligibilityReader for LiveSupplyEligibility<A> {
    async fn read(&self, pools: &[Principal]) -> SupplyEligibility {
        read_supply_eligibility(
            self.agent.as_ref(),
            self.positions.as_ref(),
            self.reservations.as_ref(),
            self.lending,
            self.caller,
            self.expected_profile,
            pools,
        )
        .await
    }

    fn wallet_is_reserved(&self, ledger: Principal) -> Result<bool, String> {
        self.reservations
            .reserved_resupply_proceeds(ledger, self.caller, None)
            .map(|amount| amount != 0u8)
            .map_err(|error| error.to_string())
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
        let balance = read_pool_funding(&account, profile, positions, reservations, pool).await;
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
    profile: Principal,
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
    let position = reservations.available_position(profile, pool, position)?;
    if position.shares == 0u8 {
        return Err(SupplyBlock::NoShares);
    }
    position
        .lending_index
        .as_ref()
        .ok_or(SupplyBlock::MissingLendingIndex)?;
    Ok(position)
}
