//! Funds a deposit once and waits for its credit into the lending position.
use super::prepare::{PreparationError, requested_amount};
use super::{SupplyAction, SupplyOperation, SupplyOperations, SupplyPhase, SupplyWallet};
use crate::{
    context::build_ic_agent,
    liquidation::{
        share_position_adapter::{SharePosition, SharePositions, ledger_of},
        share_profile_adapter::verify_share_profile,
        supply_adapter::{check_deposit, deposit_subaccount},
    },
};
use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::icp_backend::IcpBackendImpl, outbound::IcpSender, pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    outbound::{OutboundIntent, OutboundSender, PreparedSend, SendOutcome},
    ray_math::{RAY, WadRayMath},
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    types::lending_bindings::Pool,
};
use std::sync::Arc;

impl SupplyOperations {
    /// Builds a fixed transfer intent for the worker to save before funding.
    pub(super) async fn prepare_deposit(
        &self,
        operation: &mut SupplyOperation,
        source: SupplyWallet,
        token: ChainToken,
        profile: Principal,
        position: SharePosition,
    ) -> Result<(), PreparationError> {
        let pool = operation.request.pool;
        let balance_service = match source {
            SupplyWallet::Main => &self.ctx.main_service,
            SupplyWallet::Trader => &self.ctx.trader_service,
            SupplyWallet::Recovery => &self.ctx.recovery_service,
            SupplyWallet::Bridge => &self.ctx.bridge_service,
        };
        let balance = balance_service.get_balance(&token.asset_id()).await?;
        let reserved = if source == SupplyWallet::Main {
            let ledger = ledger_of(&token)?;
            self.wal
                .reserved_resupply_proceeds(ledger, operation.owner, Some(&operation.request.id))
                .map_err(|error| error.to_string())?
        } else {
            Nat::from(0u8)
        };
        let spendable = crate::utils::nat_saturating_sub(&balance.value, &reserved);
        let fee = token.fee();
        // Leaves the sending fee in the source wallet when depositing all available funds.
        let available = crate::utils::nat_saturating_sub(&spendable, &fee);
        let amount = match &operation.resupply {
            Some(resupply) => ChainTokenAmount::from_raw(
                token.clone(),
                crate::utils::nat_saturating_sub(&resupply.proceeds.received, &fee),
            ),
            None => requested_amount(token.clone(), &operation.request.amount, available.clone())?,
        };
        if operation.resupply.is_some() && amount.value <= fee {
            operation.phase = SupplyPhase::Rejected {
                reason: "proceeds retained, below deposit fees".into(),
            };
            return Ok(());
        }
        if amount.value <= fee || amount.value > available {
            if operation.resupply.is_some() {
                return Err(PreparationError::Pending(
                    "resupply proceeds are not available after fees and other reservations".into(),
                ));
            }
            return Err(PreparationError::Rejected(
                "amount must cover pool sweep fees and fit the source balance including transfer fee".into(),
            ));
        }
        if operation.resupply.is_some() {
            let pool_state: Option<Pool> = self
                .ctx
                .agent
                .call_query(
                    &self.ctx.config.lending_canister,
                    "get_pool",
                    Encode!(&pool).map_err(|error| error.to_string())?,
                )
                .await?;
            let pool_state =
                pool_state.ok_or_else(|| PreparationError::Pending("resupply pool is unavailable".into()))?;
            let net = amount.value.clone() - fee;
            let index = if pool_state.lending_index == 0u8 {
                Nat::from(RAY)
            } else {
                pool_state.lending_index
            };
            let credited = (net * RAY / index.clone()) * index.clone() / RAY;
            if credited == 0u8 {
                operation.phase = SupplyPhase::Rejected {
                    reason: "proceeds retained, deposit rounds to zero shares".into(),
                };
                return Ok(());
            }
            if pool_state
                .supply_cap
                .is_some_and(|cap| pool_state.total_supply_at_last_sync.ray_mul(&index) + credited > cap)
            {
                return Err(PreparationError::Pending(
                    "resupply amount exceeds the supply cap".into(),
                ));
            }
        }
        let subaccount = self.deposit_subaccount(profile, pool).await?;
        let to = ChainAccount::Icp(Account {
            owner: pool,
            subaccount: Some(
                subaccount
                    .try_into()
                    .map_err(|_| "invalid pool subaccount length".to_string())?,
            ),
        });
        let sender = self.sender(source).await?;
        let prepared = sender
            .prepare(&OutboundIntent {
                token,
                to,
                amount_native: amount.value,
            })
            .await?;
        operation.phase = SupplyPhase::Funding {
            prepared,
            profile,
            shares_before: position.shares,
            source_account: source.account(&self.ctx),
        };
        Ok(())
    }

    /// Advances only the saved funding or credit phase of a deposit.
    pub(super) async fn step_deposit(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        match operation.phase.clone() {
            SupplyPhase::Funding {
                prepared,
                profile,
                shares_before,
                source_account,
            } => {
                self.settle_deposit_funding(operation, prepared, profile, shares_before, source_account)
                    .await
            }
            SupplyPhase::Crediting {
                profile,
                shares_before,
                transfer,
                subaccount,
            } => {
                self.check_deposit_credit(operation, profile, shares_before, transfer, subaccount)
                    .await
            }
            _ => Ok(()),
        }
    }

    /// Settles the saved transfer and keeps an uncertain outcome reserved for review.
    async fn settle_deposit_funding(
        &self,
        operation: &mut SupplyOperation,
        prepared: PreparedSend,
        profile: Principal,
        shares_before: Nat,
        source_account: Account,
    ) -> Result<(), String> {
        let pool = operation.request.pool;
        let SupplyAction::Deposit { source } = operation.request.action else {
            return Err("funding operation is not a deposit".into());
        };
        // Stops if configuration changes would send the saved transfer from another account.
        if source.account(&self.ctx) != source_account {
            operation.park("funding account changed; restore it before rechecking");
            return Ok(());
        }
        verify_share_profile(
            self.ctx.agent.as_ref(),
            &self.ctx.config.lending_canister,
            operation.owner,
            profile,
        )
        .await
        .map_err(|e| e.to_string())?;
        let subaccount = self.deposit_subaccount(profile, pool).await?;
        // Reuses the saved transfer identity so retries cannot create a fresh payment.
        match self.sender(source).await?.settle(&prepared).await {
            SendOutcome::Landed { receipt } => {
                operation.phase = SupplyPhase::Crediting {
                    profile,
                    shares_before,
                    transfer: receipt,
                    subaccount,
                }
            }
            SendOutcome::NeverLanded { reason }
            | SendOutcome::BelowMinimum { reason }
            | SendOutcome::Reverted { reason } => operation.phase = SupplyPhase::Rejected { reason },
            SendOutcome::Open { reason } | SendOutcome::InFlight { reason } | SendOutcome::Deferred { reason } => {
                operation.note = Some(reason);
                if operation.review_due() {
                    operation.park("funding has no confirmed receipt; inspect the ledger before resolving");
                }
            }
        }
        Ok(())
    }

    /// Checks the pool credit after funding without sending another ledger transfer.
    async fn check_deposit_credit(
        &self,
        operation: &mut SupplyOperation,
        profile: Principal,
        shares_before: Nat,
        transfer: String,
        subaccount: Vec<u8>,
    ) -> Result<(), String> {
        let pool = operation.request.pool;
        let token = operation.token.as_ref().ok_or("missing operation token")?;
        let ledger = ledger_of(token)?;
        // Retries only the pool sweep after the funding transfer has a confirmed receipt.
        let reply = check_deposit(self.ctx.agent.as_ref(), pool, subaccount).await;
        operation.note = Some(match reply {
            Ok(()) => "deposit sent; waiting for lending credit".into(),
            Err(e) => format!("deposit sent; credit check pending: {e}"),
        });
        // Checks minted shares so interest growth alone cannot confirm the deposit.
        if self.positions.confirmed_position(profile, pool, ledger).await?.shares > shares_before {
            operation.phase = SupplyPhase::Completed { receipt: transfer };
        } else if operation.review_due() {
            operation
                .park("deposit transfer confirmed but no position credit; inspect pool events/refunds and recheck");
        }
        Ok(())
    }

    /// Uses the selected wallet's signing identity and source account.
    async fn sender(&self, wallet: SupplyWallet) -> Result<IcpSender<IcpBackendImpl<ic_agent::Agent>>, String> {
        let identity = match wallet {
            SupplyWallet::Main => self.ctx.config.liquidator_identity.clone(),
            SupplyWallet::Trader | SupplyWallet::Recovery => self.ctx.config.trader_identity.clone(),
            SupplyWallet::Bridge => self.ctx.config.bridge_ic_identity.clone(),
        };
        let agent = Arc::new(build_ic_agent(&self.ctx.config.ic_url, identity)?);
        Ok(IcpSender::new(
            Arc::new(IcpBackendImpl::new(agent)),
            wallet.account(&self.ctx),
        ))
    }

    /// Returns the pool's deposit address only when it has the required 32 bytes.
    pub(super) async fn deposit_subaccount(&self, profile: Principal, pool: Principal) -> Result<Vec<u8>, String> {
        deposit_subaccount(self.ctx.agent.as_ref(), profile, pool)
            .await
            .map(|subaccount| subaccount.to_vec())
    }
}
