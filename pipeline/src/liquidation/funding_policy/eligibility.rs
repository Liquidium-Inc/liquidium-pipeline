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
    /// Applies current share reservations to the observed position for planning.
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
    fn pending_debts(&self) -> Result<std::collections::HashSet<(Principal, Principal)>, String> {
        Ok(Default::default())
    }

    async fn wallet_capacity(&self, _ledger: Principal) -> Option<Result<Nat, String>> {
        None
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

    fn pending_debts(&self) -> Result<std::collections::HashSet<(Principal, Principal)>, String> {
        self.reservations.pending_debts().map_err(|error| error.to_string())
    }

    async fn wallet_capacity(&self, ledger: Principal) -> Option<Result<Nat, String>> {
        Some(
            super::read_main(&self.reservations, &self.agent, self.caller, ledger)
                .await
                .map(|funds| funds.available())
                .map_err(|error| error.to_string()),
        )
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
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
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
    let pools = read_pool_balances(debt_pools, deadline, |pool| {
        read_pool_funding(&account, profile, positions, reservations, pool)
    })
    .await;
    Ok(SupplyEligibility {
        profile: Ok(profile),
        pools,
    })
}

/// Keeps completed position reads when another pool misses the shared deadline.
pub(super) async fn read_pool_balances<F>(
    pools: &[Principal],
    deadline: tokio::time::Instant,
    read: impl Fn(Principal) -> F,
) -> HashMap<Principal, Result<SharePosition, SupplyBlock>>
where
    F: Future<Output = Result<SharePosition, SupplyBlock>>,
{
    use futures::{stream, StreamExt};
    let pools = pools.iter().copied().collect::<HashSet<_>>();
    stream::iter(pools)
        .map(|pool| {
            let position = read(pool);
            async move {
                let balance = tokio::time::timeout_at(deadline, position)
                    .await
                    .unwrap_or_else(|_| Err(SupplyBlock::Unavailable("pool position read timed out".into())));
                (pool, balance)
            }
        })
        .buffer_unordered(8)
        .collect()
        .await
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
