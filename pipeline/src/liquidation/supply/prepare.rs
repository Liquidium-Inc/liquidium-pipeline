//! Checks a queued request before preparing its funding or withdrawal.
use super::{SupplyAction, SupplyOperation, SupplyOperations, SupplyPhase};
use crate::liquidation::{
    share_position_adapter::{SharePositions, ledger_of},
    share_profile_adapter::{get_share_profile, resolve_share_profile},
    supply_adapter::{list_supply_pools, token_for_ledger},
};
use candid::{Nat, Principal};
use liquidium_pipeline_core::{
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    types::protocol_types::AssetType,
};

#[derive(Debug)]
pub(super) enum PreparationError {
    Frozen,
    /// Closes a request that failed validation before funds could move.
    Rejected(String),
    /// Keeps the saved phase unchanged when a dependency cannot answer.
    Pending(String),
}

impl From<String> for PreparationError {
    fn from(reason: String) -> Self {
        Self::Pending(reason)
    }
}

/// Returns the available amount for `all`, or parses an exact amount with the token's decimals.
pub(super) fn requested_amount(
    token: ChainToken,
    request: &str,
    available: Nat,
) -> Result<ChainTokenAmount, PreparationError> {
    if request.trim().eq_ignore_ascii_case("all") {
        Ok(ChainTokenAmount::from_raw(token, available))
    } else {
        ChainTokenAmount::from_decimal_str(token, request).map_err(PreparationError::Rejected)
    }
}

/// Rejects a missing or changed deposit asset before reading the wallet or preparing a transfer.
pub(super) fn check_deposit_asset(action: &SupplyAction, token: &ChainToken) -> Result<(), PreparationError> {
    if let SupplyAction::Deposit { asset, .. } = action
        && asset.as_ref() != Some(&token.asset_id())
    {
        return Err(PreparationError::Rejected(
            "deposit asset missing or changed, refresh the pool and submit again".into(),
        ));
    }
    Ok(())
}

impl SupplyOperations {
    /// Rejects invalid requests and leaves dependency failures pending for a later tick.
    pub(super) async fn prepare(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        let result = self.prepare_request(operation).await;
        Self::finish_preparation(operation, result)
    }

    pub(super) fn finish_preparation(
        operation: &mut SupplyOperation,
        result: Result<(), PreparationError>,
    ) -> Result<(), String> {
        match result {
            Ok(()) => {
                if matches!(operation.phase, SupplyPhase::Funding { .. }) {
                    operation.restart_review();
                }
                Ok(())
            }
            Err(PreparationError::Frozen) => {
                if operation.resupply.is_some() {
                    operation.phase = SupplyPhase::Queued;
                    operation.resupply_wallet_debit = None;
                    operation.restart_review();
                    operation.note = Some("waiting for the pool to unfreeze before refilling".into());
                } else {
                    operation.phase = SupplyPhase::Rejected {
                        reason: "pool is frozen".into(),
                    };
                }
                Ok(())
            }
            Err(PreparationError::Rejected(reason)) if operation.resupply.is_some() => Err(reason),
            Err(PreparationError::Rejected(reason)) => {
                operation.phase = SupplyPhase::Rejected { reason };
                Ok(())
            }
            Err(PreparationError::Pending(reason)) => Err(reason),
        }
    }

    async fn prepare_request(&self, operation: &mut SupplyOperation) -> Result<(), PreparationError> {
        let pool = operation.request.pool;
        let deposit = matches!(operation.request.action, SupplyAction::Deposit { .. });
        let token = self.checked_pool_token(pool, deposit).await?;
        check_deposit_asset(&operation.request.action, &token)?;
        operation.token = Some(token.clone());
        let profile = self
            .supply_profile(operation.owner, deposit && operation.resupply.is_none())
            .await?;
        if let Some(resupply) = &operation.resupply
            && (profile != resupply.proceeds.profile || token.asset_id() != resupply.proceeds.token.asset_id()
                || token.decimals() != resupply.proceeds.token.decimals())
        {
            return Err(PreparationError::Pending(
                "resupply profile or token metadata changed".into(),
            ));
        }
        match operation.request.action {
            SupplyAction::Deposit { source, .. } => self.prepare_deposit(operation, source, token, profile).await,
            SupplyAction::Withdraw => {
                let ledger = ledger_of(&token)?;
                let position = self.positions.confirmed_position(profile, pool, ledger).await?;
                self.prepare_withdrawal(operation, token, profile, position).await
            }
        }
    }

    /// Returns a registered pool's token only when manual supply changes are allowed.
    async fn checked_pool_token(&self, pool: Principal, deposit: bool) -> Result<ChainToken, PreparationError> {
        // Blocks withdrawals against held liquidation shares and all actions during uncertain share changes.
        if self
            .wal
            .liquidation_supply_busy(pool, deposit)
            .map_err(|e| e.to_string())?
        {
            return Err(PreparationError::Rejected(
                "pool has liquidation-owned shares or an unresolved share withdrawal/payout".into(),
            ));
        }
        let pools = list_supply_pools(self.ctx.agent.as_ref(), self.ctx.config.lending_canister).await?;
        let pool_info = pools
            .iter()
            .find(|pool_info| pool_info.principal == pool)
            .ok_or_else(|| PreparationError::Rejected("pool is not registered".into()))?;
        if pool_info.frozen {
            return Err(PreparationError::Frozen);
        }
        let AssetType::CkAsset(ledger) = pool_info.asset_type else {
            return Err(PreparationError::Rejected("pool ledger is unknown".into()));
        };
        token_for_ledger(&self.ctx.registry, ledger)
            .ok_or_else(|| PreparationError::Rejected("pool ledger is not in the token registry".into()))
    }

    /// Creates a profile for deposits and requires an existing profile for withdrawals.
    async fn supply_profile(&self, owner: Principal, deposit: bool) -> Result<Principal, PreparationError> {
        if deposit {
            resolve_share_profile(self.ctx.agent.as_ref(), &self.ctx.config.lending_canister, owner)
                .await
                .map_err(|error| PreparationError::Pending(error.to_string()))
        } else {
            get_share_profile(self.ctx.agent.as_ref(), &self.ctx.config.lending_canister, owner)
                .await
                .map_err(|error| PreparationError::Pending(error.to_string()))?
                .ok_or_else(|| PreparationError::Rejected("no lending profile".into()))
        }
    }
}
