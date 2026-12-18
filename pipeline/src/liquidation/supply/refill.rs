//! Supplies available Resupply balances independently of liquidation settlement.
use super::{
    OPERATION_STEP_TIMEOUT, SupplyAction, SupplyOperation, SupplyOperations, SupplyPhase, SupplyRequest, SupplyWallet,
};
use crate::liquidation::supply_adapter::{list_supply_pools, read_supply_account, token_for_ledger};
use candid::Principal;
use futures::{StreamExt, stream};
use liquidium_pipeline_core::types::protocol_types::{AssetType, LendingSupplyPool};
use std::{collections::BTreeMap, sync::atomic::Ordering, time::Instant};

/// Resolves each ledger before checking freezes so a paused pool cannot redirect funds.
pub(super) fn refill_routes(
    pools: &[LendingSupplyPool],
    choices: &BTreeMap<Principal, Principal>,
) -> BTreeMap<Principal, Principal> {
    let mut candidates = BTreeMap::new();
    for pool in pools {
        let AssetType::CkAsset(ledger) = pool.asset_type else {
            continue;
        };
        if choices.get(&ledger).is_some_and(|choice| *choice != pool.principal) {
            continue;
        }
        candidates
            .entry(ledger)
            .and_modify(|candidate| *candidate = None)
            .or_insert(Some(pool));
    }
    candidates
        .into_iter()
        .filter_map(|(ledger, candidate)| {
            let pool = candidate?;
            (!pool.frozen).then_some((ledger, pool.principal))
        })
        .collect()
}

impl SupplyOperations {
    /// Revalidates the destination of a prepared transfer after a restart or configuration change.
    pub(super) async fn refill_route_current(
        &self,
        profile: Principal,
        ledger: Principal,
        pool: Principal,
    ) -> Result<bool, String> {
        let config = &self.ctx.config;
        if config
            .liquidation_funding
            .expected_profile
            .is_some_and(|expected| expected != profile)
        {
            return Ok(false);
        }
        let pools = list_supply_pools(self.ctx.agent.as_ref(), config.lending_canister).await?;
        Ok(refill_routes(&pools, &config.liquidation_funding.refill_pools).get(&ledger) == Some(&pool))
    }

    /// Rotates past slow ledgers and keeps all network calls outside the journal transaction.
    pub(super) async fn refill_balances(&self) -> anyhow::Result<()> {
        let config = &self.ctx.config;
        let account = read_supply_account(
            self.ctx.agent.as_ref(),
            config.lending_canister,
            config.liquidator_principal,
        )
        .await?;
        let Some(profile) = account.profile else { return Ok(()) };
        if config
            .liquidation_funding
            .expected_profile
            .is_some_and(|expected| expected != profile)
        {
            anyhow::bail!("linked profile differs from LIQUIDATION_FUNDING_PROFILE");
        }
        let mut routes: Vec<_> = refill_routes(&account.pools, &config.liquidation_funding.refill_pools)
            .into_iter()
            .filter_map(|(ledger, pool)| Some((pool, token_for_ledger(&self.ctx.registry, ledger)?)))
            .collect();
        if routes.is_empty() {
            return Ok(());
        }
        let start = self.resupply_cursor.load(Ordering::Relaxed) % routes.len();
        routes.rotate_left(start);
        let started = Instant::now();
        stream::iter(routes)
            .for_each_concurrent(4, |(pool, token)| async move {
                let remaining = OPERATION_STEP_TIMEOUT.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return;
                }
                self.resupply_cursor.fetch_add(1, Ordering::Relaxed);
                let prepare = async {
                    if self.wal.supply_pool_busy(pool)? {
                        return Ok(());
                    }
                    let request = SupplyRequest {
                        id: uuid::Uuid::new_v4().to_string(),
                        pool,
                        action: SupplyAction::Deposit {
                            source: SupplyWallet::Resupply,
                        },
                        amount: "all".into(),
                    };
                    let mut op = SupplyOperation::new(
                        request,
                        config.liquidator_principal,
                        config.lending_canister,
                        config.ic_url.clone(),
                    );
                    op.token = Some(token.clone());
                    self.prepare_deposit(&mut op, SupplyWallet::Resupply, token, profile)
                        .await
                        .map_err(|error| anyhow::anyhow!("could not prepare automatic deposit: {error:?}"))?;
                    if matches!(op.phase, SupplyPhase::Funding { .. }) {
                        self.wal.start_resupply(op)?;
                    }
                    Ok::<_, anyhow::Error>(())
                };
                match tokio::time::timeout(remaining, prepare).await {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => tracing::warn!(%pool, %error, "Refill deferred"),
                    Err(_) => tracing::warn!(%pool, "Refill preparation timed out"),
                }
            })
            .await;
        Ok(())
    }
}
