//! Funds a deposit once and waits for its credit into the lending position.
use super::deposit_credit::DepositOutcome;
use super::prepare::{PreparationError, requested_amount};
use super::{SupplyAction, SupplyOperation, SupplyOperations, SupplyPhase, SupplyWallet};
use crate::{
    context::build_ic_agent,
    liquidation::{
        share_position_adapter::ledger_of,
        supply_adapter::{VerifiedDeposit, check_deposit, verify_deposit},
    },
    outbound::driver::LedgerTransferAttempt,
    persistance::sqlite::SqliteWalStore,
};
use candid::{Encode, Nat, Principal};
use ic_agent::agent::RequestStatusResponse;
use icrc_ledger_types::icrc1::{account::Account, transfer::TransferError};
use liquidium_pipeline_connectors::{
    backend::{
        icp_backend::{IcpBackend, IcpBackendImpl},
        ledger_history_backend::{AccountEntry, LedgerHistoryBackend},
    },
    outbound::{IcpSend, IcpSender},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    outbound::{OutboundIntent, OutboundSender, SendOutcome},
    ray_math::{RAY, WadRayMath},
    tokens::chain_token::ChainToken,
    types::lending_bindings::Pool,
};
use std::sync::Arc;

/// Pins the current ledger fee to a fresh refill before sizing or reserving it.
pub(super) async fn refresh_refill_fee(backend: &impl IcpBackend, token: &mut ChainToken) -> Result<(), String> {
    let ChainToken::Icp { ledger, fee, .. } = token else {
        return Err("refill requires an ICP ledger".into());
    };
    *fee = backend.icrc1_fee(*ledger).await?;
    Ok(())
}

/// Saves the replay marker before the first send so recovery preserves an unknown outcome.
pub(crate) async fn send_deposit_funding(
    wal: &SqliteWalStore,
    operation: &mut SupplyOperation,
    sender: &dyn OutboundSender,
    subaccount: Vec<u8>,
) -> Result<(), String> {
    if operation.expire_unsent_refill() {
        return Ok(());
    }
    let SupplyPhase::Funding {
        ref prepared,
        profile,
        ..
    } = operation.phase
    else {
        return Err("deposit does not have a saved funding transfer".into());
    };
    if operation.replay_due_for_review() {
        operation.park("funding replay expired during verification; inspect the original transfer");
        return Ok(());
    }
    let attempt = operation.funding_attempt;
    if attempt == LedgerTransferAttempt::First {
        operation.funding_attempt = LedgerTransferAttempt::Replay;
        wal.save_supply_operation(operation)
            .map_err(|error| error.to_string())?;
        // Stops a first refill if the journal write used up the remaining submission window.
        if let Some(rejected) = operation.expired_refill(attempt) {
            operation.phase = rejected;
            return Ok(());
        }
    }
    match attempt.send(sender, prepared).await {
        SendOutcome::Landed { receipt } => operation.funding_landed(profile, receipt, subaccount),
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

/// Uses the current cap for both preparation and the final check before each send.
pub(super) struct RefillCapacity {
    index: Nat,
    room: Option<Nat>,
}

impl RefillCapacity {
    fn from_pool(pool: &Pool) -> Option<Self> {
        Self::new(
            pool.frozen,
            &pool.lending_index,
            &pool.total_supply_at_last_sync,
            pool.supply_cap.as_ref(),
        )
    }

    pub(super) fn new(frozen: bool, index: &Nat, supply: &Nat, cap: Option<&Nat>) -> Option<Self> {
        if frozen {
            return None;
        }
        let index = if index == &0u8 { Nat::from(RAY) } else { index.clone() };
        let room = cap.map(|cap| crate::utils::nat_saturating_sub(cap, &supply.ray_mul(&index)));
        if room.as_ref().is_some_and(|room| room == &0u8) {
            return None;
        }
        Some(Self { index, room })
    }

    /// Leaves one percent of remaining room for interest between preparation and pool credit.
    pub(super) fn transfer(&self, spendable: &Nat, fee: &Nat) -> Option<Nat> {
        let mut net = crate::utils::nat_saturating_sub(spendable, &(fee.clone() * 2u8));
        if let Some(room) = &self.room {
            net = net.min(room.clone() * 99u8 / 100u8);
        }
        self.fits(&net).then(|| net + fee.clone())
    }

    /// Checks the exact net credit against live room without subtracting the buffer twice.
    pub(super) fn fits(&self, net: &Nat) -> bool {
        if self.room.as_ref().is_some_and(|room| net > room) {
            return false;
        }
        let shares = net.clone() * RAY / self.index.clone();
        shares * self.index.clone() / RAY != 0u8
    }
}

impl SupplyOperation {
    fn funding_landed(&mut self, profile: Principal, transfer: String, subaccount: Vec<u8>) {
        self.restart_review();
        self.phase = SupplyPhase::Crediting {
            profile,
            transfer,
            subaccount,
        };
    }

    /// Returns the original funding subaccount even if the pool no longer accepts new deposits.
    pub(super) fn saved_deposit_subaccount(&self, send: &IcpSend) -> Result<[u8; 32], String> {
        let ChainAccount::Icp(Account {
            owner,
            subaccount: Some(subaccount),
        }) = &send.to
        else {
            return Err("missing saved deposit subaccount".into());
        };
        if *owner != self.request.pool || send.ledger != ledger_of(self.token.as_ref().ok_or("missing deposit token")?)?
        {
            return Err("saved deposit destination does not match the operation".into());
        }
        Ok(*subaccount)
    }

    fn replay_due_for_review(&self) -> bool {
        self.funding_attempt == LedgerTransferAttempt::Replay && self.review_due()
    }

    /// Returns the saved send only when the verified deposit account and ledger still match.
    pub(super) fn funding_for(&self, route: &VerifiedDeposit) -> Result<Option<IcpSend>, String> {
        let SupplyPhase::Funding { prepared, .. } = &self.phase else {
            return Err("missing deposit transfer".into());
        };
        let send = IcpSend::from_prepared(prepared)?;
        let ledger = ledger_of(self.token.as_ref().ok_or("missing deposit token")?)?;
        Ok(
            (route.pool == self.request.pool && send.ledger == ledger && send.to == ChainAccount::Icp(route.account()))
                .then_some(send),
        )
    }

    /// Checks the original receipt without transmitting to an ineligible pool.
    pub(super) async fn blocked_funding<F: Future<Output = Result<Vec<AccountEntry>, String>> + Send>(
        &mut self,
        agent: &impl PipelineAgent,
        history: impl Fn(Option<u64>) -> F + Send,
    ) -> Result<(), String> {
        if self.funding_attempt == LedgerTransferAttempt::First && self.transfer_ingress.is_none() {
            self.phase = SupplyPhase::Rejected {
                reason: "deposit destination or capacity changed before sending".into(),
            };
            return Ok(());
        }
        let SupplyPhase::Funding {
            prepared,
            profile,
            source_account,
        } = &self.phase
        else {
            return Err("missing refill transfer".into());
        };
        let send = IcpSend::from_prepared(prepared)?;
        let subaccount = self.saved_deposit_subaccount(&send)?;
        let reply = match &self.transfer_ingress {
            Some(id) => agent.read_ingress_status(send.ledger, id).await.ok(),
            None => None,
        };
        let receipt = match reply {
            Some(RequestStatusResponse::Replied(reply)) => {
                candid::decode_one::<Result<Nat, TransferError>>(&reply.arg).ok()
            }
            _ => None,
        };
        let receipt = match receipt {
            Some(Ok(block) | Err(TransferError::Duplicate { duplicate_of: block })) => block,
            _ => crate::outbound::main_wallet::landed_wallet_transfer(history, *source_account, &send)
                .await?
                .map(Nat::from)
                .ok_or("deposit paused while the original transfer is unresolved")?,
        };
        self.funding_landed(*profile, receipt.to_string(), subaccount.to_vec());
        Ok(())
    }

    /// Releases the pool on a matched decision without anticipating a refund.
    pub(super) fn apply_deposit_outcome(
        &mut self,
        profile: Principal,
        transfer: String,
        outcome: Option<(DepositOutcome, u128)>,
    ) {
        match outcome {
            Some((DepositOutcome::Confirmed, _)) => {
                self.deposit_profile = Some(profile);
                self.phase = SupplyPhase::Completed { receipt: transfer };
            }
            Some((DepositOutcome::Rejected, event)) => {
                self.note = Some("Lending rejected the deposit. Check the refund separately.".into());
                self.phase = SupplyPhase::DepositRejected { transfer, event };
            }
            None if self.review_due() => {
                self.park("deposit transfer confirmed but no position credit; inspect pool events/refunds and recheck")
            }
            None => {}
        }
    }
}

impl SupplyOperations {
    /// Checks the journal's identity and network before resolving a funding destination.
    async fn verified_deposit(
        &self,
        operation: &SupplyOperation,
        profile: Principal,
    ) -> Result<Option<VerifiedDeposit>, String> {
        if !self.matches_config(operation) {
            return Err("restore the original owner and network to verify a deposit".into());
        }
        let ledger = ledger_of(operation.token.as_ref().ok_or("missing deposit token")?)?;
        let verified = verify_deposit(
            self.ctx.agent.as_ref(),
            operation.lending_canister,
            operation.owner,
            profile,
            operation.request.pool,
            ledger,
        )
        .await?;
        Ok(verified.filter(|route| {
            !operation.request.action.uses_resupply()
                || self.refill_route_current(profile, ledger, route.pool, &route.pools)
        }))
    }

    /// Reads the pool again before each refill send because a freeze can follow preparation.
    async fn refill_pool(&self, pool: Principal, ledger: Principal) -> Result<Pool, String> {
        let state: Option<Pool> = self
            .ctx
            .agent
            .call_update(
                &self.ctx.config.lending_canister,
                "get_pool",
                Encode!(&pool).map_err(|error| error.to_string())?,
            )
            .await?;
        let state = state.ok_or("resupply pool is unavailable")?;
        if state.principal != pool
            || state.asset_type != liquidium_pipeline_core::types::lending_bindings::AssetType::CkAsset(ledger)
        {
            return Err("resupply pool ledger changed".into());
        }
        Ok(state)
    }

    /// Builds a fixed transfer intent for the worker to save before funding.
    pub(super) async fn prepare_deposit(
        &self,
        operation: &mut SupplyOperation,
        source: SupplyWallet,
        mut token: ChainToken,
        profile: Principal,
    ) -> Result<(), PreparationError> {
        let pool = operation.request.pool;
        use crate::accounting::wallet::{Wallet, WalletFunds};
        let asset = token.asset_id();
        let mut wallet_funds = None;
        let spendable = match source {
            SupplyWallet::Main | SupplyWallet::Resupply | SupplyWallet::Trader => {
                let wallet = if source == SupplyWallet::Main {
                    Wallet::Main(operation.owner)
                } else if source == SupplyWallet::Trader {
                    Wallet::Trader(self.ctx.config.trader_principal)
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
            SupplyWallet::Recovery => self.ctx.recovery_service.get_balance(&asset).await?.value,
            SupplyWallet::Bridge => self.ctx.bridge_service.get_balance(&asset).await?.value,
        };
        if source == SupplyWallet::Resupply {
            if spendable == 0u8 {
                return Ok(());
            }
            refresh_refill_fee(&IcpBackendImpl::new(self.ctx.agent.clone()), &mut token).await?;
            operation.token = Some(token.clone());
        }
        let fee = token.fee();
        // Leaves the sending fee in the source wallet when depositing all available funds.
        let available = crate::utils::nat_saturating_sub(&spendable, &fee);
        let amount = if source == SupplyWallet::Resupply {
            if spendable <= fee.clone() * 2u8 {
                return Ok(());
            }
            let pool_state = self.refill_pool(pool, ledger_of(&token)?).await?;
            let Some(amount) =
                RefillCapacity::from_pool(&pool_state).and_then(|capacity| capacity.transfer(&spendable, &fee))
            else {
                return Ok(());
            };
            operation.request.amount = liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount::from_raw(
                token.clone(),
                amount.clone(),
            )
            .formatted();
            amount
        } else {
            requested_amount(token.clone(), &operation.request.amount, available.clone())?.value
        };
        if amount <= fee || amount > available {
            return Err(PreparationError::Rejected(
                "amount must cover pool sweep fees and fit the source balance including transfer fee".into(),
            ));
        }
        let Some(verified) = self.verified_deposit(operation, profile).await? else {
            return Err(PreparationError::Rejected("deposit route is no longer eligible".into()));
        };
        let to = ChainAccount::Icp(verified.account());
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
        match operation.effective_phase().clone() {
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

    /// Checks the current fee and capacity after verifying the refill address.
    async fn refill_fits(&self, pool: Principal, token: &ChainToken, send: &IcpSend) -> Result<bool, String> {
        let fee = token.fee();
        if send.fee.as_ref() != Some(&fee) {
            return Ok(false);
        }
        let net = crate::utils::nat_saturating_sub(&send.amount, &fee);
        let state = self.refill_pool(pool, send.ledger).await?;
        Ok(RefillCapacity::from_pool(&state).is_some_and(|capacity| capacity.fits(&net)))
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
        let token = operation.token.as_ref().ok_or("missing deposit token")?;
        let ledger = ledger_of(token)?;
        if !operation.replay_due_for_review()
            && let Some(route) = self.verified_deposit(operation, profile).await?
            && let Some(send) = operation.funding_for(&route)?
            && (source != SupplyWallet::Resupply || self.refill_fits(pool, token, &send).await?)
        {
            let sender = self.sender(source, &operation.request.id).await?;
            return send_deposit_funding(&self.wal, operation, &sender, route.subaccount.to_vec()).await;
        }
        let agent = self.funding_agent(source)?;
        operation
            .blocked_funding(&agent, |before| {
                self.history.replicated_page(ledger, source_account, before, 100)
            })
            .await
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
        if operation.deposit_sweep.is_none()
            && operation.sweep_scan.before.is_none()
            && !matches!(operation.phase, SupplyPhase::NeedsReview { .. })
        {
            // Retries the pool sweep without sending another funding transfer.
            let reply = check_deposit(self.ctx.agent.as_ref(), pool, &subaccount).await;
            operation.note = Some(match reply {
                Ok(()) => "deposit sent; waiting for lending credit".into(),
                Err(e) => format!("deposit sent; credit check pending: {e}"),
            });
        }
        let outcome = self
            .find_deposit_outcome(operation, profile, &transfer, &subaccount)
            .await?;
        operation.apply_deposit_outcome(profile, transfer, outcome);
        Ok(())
    }

    fn funding_agent(&self, wallet: SupplyWallet) -> Result<ic_agent::Agent, String> {
        let identity = match wallet {
            SupplyWallet::Main => self.ctx.config.liquidator_identity.clone(),
            SupplyWallet::Resupply => self.ctx.config.resupply_identity.clone(),
            SupplyWallet::Trader | SupplyWallet::Recovery => self.ctx.config.trader_identity.clone(),
            SupplyWallet::Bridge => self.ctx.config.bridge_ic_identity.clone(),
        };
        build_ic_agent(&self.ctx.config.ic_url, identity)
    }

    /// Uses the selected wallet's signing identity and source account.
    async fn sender(
        &self,
        wallet: SupplyWallet,
        id: &str,
    ) -> Result<IcpSender<IcpBackendImpl<ic_agent::Agent>>, String> {
        let agent = Arc::new(self.funding_agent(wallet)?);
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
        )
        .single_attempt())
    }
}
