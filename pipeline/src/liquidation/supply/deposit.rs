//! Funds a deposit once and waits for its credit into the lending position.
use super::prepare::{PreparationError, requested_amount};
use super::{SupplyAction, SupplyOperation, SupplyOperations, SupplyPhase, SupplyWallet};
use crate::{
    context::build_ic_agent,
    liquidation::{
        share_position_adapter::ledger_of,
        share_profile_adapter::verify_share_profile,
        supply_adapter::{check_deposit, deposit_subaccount},
    },
    outbound::driver::LedgerTransferAttempt,
    persistance::sqlite::SqliteWalStore,
};
use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::icp_backend::IcpBackendImpl, outbound::IcpSender, pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    outbound::{OutboundIntent, OutboundSender, SendOutcome},
    ray_math::{RAY, WadRayMath},
    tokens::chain_token::ChainToken,
    types::lending_bindings::Pool,
};
use std::sync::Arc;

/// Saves the replay marker before the first send so recovery preserves an unknown outcome.
pub(crate) async fn send_deposit_funding(
    wal: &SqliteWalStore,
    operation: &mut SupplyOperation,
    sender: &dyn OutboundSender,
    subaccount: Vec<u8>,
) -> Result<(), String> {
    let SupplyPhase::Funding {
        ref prepared,
        profile,
        ..
    } = operation.phase
    else {
        return Err("deposit does not have a saved funding transfer".into());
    };
    let attempt = operation.funding_attempt;
    if attempt == LedgerTransferAttempt::First {
        operation.funding_attempt = LedgerTransferAttempt::Replay;
        wal.save_supply_operation(operation)
            .map_err(|error| error.to_string())?;
    }
    match attempt.send(sender, prepared).await {
        SendOutcome::Landed { receipt } => {
            operation.restart_review();
            operation.phase = SupplyPhase::Crediting {
                profile,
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

/// Returns the transfer amount after fitting the net supply credit to the pool cap.
pub(super) fn resupply_transfer_amount(
    received: &Nat,
    spendable: &Nat,
    fee: &Nat,
    lending_index: &Nat,
    total_supply: &Nat,
    supply_cap: Option<&Nat>,
) -> Option<Nat> {
    use crate::utils::nat_saturating_sub;

    let index = if lending_index == &0u8 {
        Nat::from(RAY)
    } else {
        lending_index.clone()
    };
    let net = nat_saturating_sub(received.min(spendable), &(fee.clone() + fee.clone()));
    let net = match supply_cap {
        Some(cap) => net.min(nat_saturating_sub(cap, &total_supply.ray_mul(&index))),
        None => net,
    };
    let shares = net.clone() * RAY / index.clone();
    (shares * index / RAY != 0u8).then(|| net + fee.clone())
}

impl SupplyOperations {
    /// Reads the pool again before the first refill send because a freeze can follow preparation.
    async fn refill_pool(&self, pool: Principal) -> Result<Pool, String> {
        let state: Option<Pool> = self
            .ctx
            .agent
            .call_query(
                &self.ctx.config.lending_canister,
                "get_pool",
                Encode!(&pool).map_err(|error| error.to_string())?,
            )
            .await?;
        state.ok_or_else(|| "resupply pool is unavailable".into())
    }

    /// Builds a fixed transfer intent for the worker to save before funding.
    pub(super) async fn prepare_deposit(
        &self,
        operation: &mut SupplyOperation,
        source: SupplyWallet,
        token: ChainToken,
        profile: Principal,
    ) -> Result<(), PreparationError> {
        let pool = operation.request.pool;
        use crate::accounting::wallet::{Wallet, WalletFunds};
        let asset = token.asset_id();
        let mut wallet_funds = None;
        let spendable = match source {
            SupplyWallet::Main | SupplyWallet::Resupply => {
                let wallet = if source == SupplyWallet::Main {
                    Wallet::Main(operation.owner)
                } else {
                    Wallet::Resupply(self.ctx.config.resupply_principal)
                };
                let funds = WalletFunds::read(&self.wal, self.ctx.agent.as_ref(), wallet, ledger_of(&token)?)
                    .await
                    .map_err(|error| error.to_string())?;
                let available = funds.available();
                wallet_funds = Some(funds);
                available
            }
            SupplyWallet::Trader => self.ctx.trader_service.get_balance(&asset).await?.value,
            SupplyWallet::Recovery => self.ctx.recovery_service.get_balance(&asset).await?.value,
            SupplyWallet::Bridge => self.ctx.bridge_service.get_balance(&asset).await?.value,
        };
        let fee = token.fee();
        // Leaves the sending fee in the source wallet when depositing all available funds.
        let available = crate::utils::nat_saturating_sub(&spendable, &fee);
        let amount = if let Some(resupply) = &operation.resupply {
            let pool_state = self.refill_pool(pool).await?;
            if pool_state.frozen {
                return Err(PreparationError::Frozen);
            }
            let Some(amount) = resupply_transfer_amount(
                &resupply.proceeds.received,
                &spendable,
                &fee,
                &pool_state.lending_index,
                &pool_state.total_supply_at_last_sync,
                pool_state.supply_cap.as_ref(),
            ) else {
                operation.phase = SupplyPhase::Rejected {
                    reason: "waiting for spendable funds and room under the pool cap".into(),
                };
                return Ok(());
            };
            amount
        } else {
            requested_amount(token.clone(), &operation.request.amount, available.clone())?.value
        };
        if amount <= fee || amount > available {
            if operation.resupply.is_some() {
                return Err(PreparationError::Pending(
                    "resupply proceeds are not available after fees and other reservations".into(),
                ));
            }
            return Err(PreparationError::Rejected(
                "amount must cover pool sweep fees and fit the source balance including transfer fee".into(),
            ));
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
        let sender = self.sender(source, &operation.request.id).await?;
        let prepared = sender.prepare_with_fee(
            &OutboundIntent {
                token,
                to,
                amount_native: amount.clone(),
            },
            fee.clone(),
        )?;
        operation.wallet_funds = wallet_funds;
        operation.phase = SupplyPhase::Funding {
            prepared,
            profile,
            source_account: source.account(&self.ctx),
        };
        operation.funding_attempt = LedgerTransferAttempt::First;
        Ok(())
    }

    /// Advances only the saved funding or credit phase of a deposit.
    pub(super) async fn step_deposit(&self, operation: &mut SupplyOperation) -> Result<(), String> {
        match operation.phase.clone() {
            SupplyPhase::Funding {
                profile, source_account, ..
            } => self.settle_deposit_funding(operation, profile, source_account).await,
            SupplyPhase::Crediting {
                profile,
                transfer,
                subaccount,
                ..
            } => {
                self.check_deposit_credit(operation, profile, transfer, subaccount)
                    .await
            }
            _ => Ok(()),
        }
    }

    /// Settles the saved transfer and keeps an uncertain outcome reserved for review.
    async fn settle_deposit_funding(
        &self,
        operation: &mut SupplyOperation,
        profile: Principal,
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
        let sender = self.sender(source, &operation.request.id).await?;
        if let Some(batch) = &operation.resupply
            && operation.funding_attempt == LedgerTransferAttempt::First
        {
            let state = self.refill_pool(pool).await?;
            let fee = operation.token.as_ref().ok_or("missing refill token")?.fee();
            let debit = &batch.proceeds.received;
            let allowed = resupply_transfer_amount(
                debit,
                debit,
                &fee,
                &state.lending_index,
                &state.total_supply_at_last_sync,
                state.supply_cap.as_ref(),
            );
            if state.frozen {
                return Self::finish_preparation(operation, Err(PreparationError::Frozen));
            }
            if !allowed.is_some_and(|amount| amount + fee == *debit) {
                operation.phase = SupplyPhase::Rejected {
                    reason: "pool capacity changed before sending, will prepare a new refill".into(),
                };
                return Ok(());
            }
        }
        send_deposit_funding(&self.wal, operation, &sender, subaccount).await
    }

    /// Checks the pool credit after funding without sending another ledger transfer.
    async fn check_deposit_credit(
        &self,
        operation: &mut SupplyOperation,
        profile: Principal,
        transfer: String,
        subaccount: Vec<u8>,
    ) -> Result<(), String> {
        let pool = operation.request.pool;
        if operation.deposit_sweep.is_none() {
            // Retries the pool sweep without sending another funding transfer.
            let reply = check_deposit(self.ctx.agent.as_ref(), pool, &subaccount).await;
            operation.note = Some(match reply {
                Ok(()) => "deposit sent; waiting for lending credit".into(),
                Err(e) => format!("deposit sent; credit check pending: {e}"),
            });
        }
        if self
            .find_deposit_credit(operation, profile, &transfer, &subaccount)
            .await?
        {
            operation.phase = SupplyPhase::Completed { receipt: transfer };
        } else if operation.review_due() {
            operation
                .park("deposit transfer confirmed but no position credit; inspect pool events/refunds and recheck");
        }
        Ok(())
    }

    /// Uses the selected wallet's signing identity and source account.
    async fn sender(
        &self,
        wallet: SupplyWallet,
        id: &str,
    ) -> Result<IcpSender<IcpBackendImpl<ic_agent::Agent>>, String> {
        let identity = match wallet {
            SupplyWallet::Main => self.ctx.config.liquidator_identity.clone(),
            SupplyWallet::Resupply => self.ctx.config.resupply_identity.clone(),
            SupplyWallet::Trader | SupplyWallet::Recovery => self.ctx.config.trader_identity.clone(),
            SupplyWallet::Bridge => self.ctx.config.bridge_ic_identity.clone(),
        };
        let agent = Arc::new(build_ic_agent(&self.ctx.config.ic_url, identity)?);
        let wal = self.wal.clone();
        let id = id.to_owned();
        Ok(IcpSender::new(
            Arc::new(IcpBackendImpl::new(agent).with_ingress(Arc::new(move |update| {
                wal.track_transfer(
                    &id,
                    update,
                    crate::persistance::main_transfers::TransferJournal::Deposit,
                )
                .map_err(|error| error.to_string())
            }))),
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
