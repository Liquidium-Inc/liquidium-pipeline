use std::sync::Arc;

use crate::{
    finalizers::finalizer::{Finalizer, FinalizerError, FinalizerResult, RECOVERY_SWAPPER, UnswappedCollateral},
    finalizers::multi_venue::{
        IcpswapFirstPlanInput, IcpswapFirstPlanner, IcpswapFirstPlannerConfig, IcpswapFirstPlannerError,
        MultiVenueAdapter, VenueLegProgress,
    },
    liquidation::{
        collateral_payout_utils::recovery_ledger, ledger_party_utils::is_default_account, supply_service::ledger_block,
    },
    persistance::{
        FINALIZER_META_V2_VERSION, FinalizerDecisionSnapshot, FinalizerMetaPayload, FinalizerMetaV2, LiqMetaWrapper,
        MultiVenueAllocationSnapshot, MultiVenueExecutionOutcome, MultiVenueExecutionState, RecoverySweepState,
        RecoverySweepStatus, VenueAllocationSnapshot, VenueLegFailure, VenueLegState, VenueLegStatus, WalStore,
    },
    price_oracle::price_oracle::PriceOracle,
    stages::executor::ExecutionReceipt,
    utils::{ICP_LEDGER_PRINCIPAL, now_ts},
    wal::{decode_receipt_wrapper, encode_meta, liq_id_from_receipt, wal_load},
    watchdog::{Watchdog, WatchdogEvent, noop_watchdog},
};
use async_trait::async_trait;
use candid::{Nat, Principal};
use ic_ledger_types::{AccountIdentifier, Subaccount};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::LedgerHistoryBackend;
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    transfer::actions::{TransferActions, TransferFailure},
    types::{
        protocol_types::{LiquidationResult, TransferStatus},
        side_cost::SideCost,
    },
};
use tracing::{debug, info, warn};

use super::parent_leg_checkpoint::ParentLegCheckpoint;
use crate::finalizers::multi_venue::planning::venue_registry::VenueRegistry;

struct RecoverySweepRuntime {
    trader_transfers: Arc<dyn TransferActions + Send + Sync>,
    recovery_account: Account,
}

/// One liquidation's committed finalization envelope, plus whether this
/// invocation is the one that planned it.
///
/// `freshly_planned` is the submission gate for recovery sweeps: only the call
/// that durably wrote the transfer may submit it. Anything that reads the same
/// state back — a later cycle, a restarted process, a cancelled stage — cannot
/// distinguish "never submitted" from "submitted with an unknown outcome", so
/// it parks for an operator instead.
struct LoadedFinalization {
    row: crate::persistance::LiqResultRecord,
    wrapper: LiqMetaWrapper,
    payload: FinalizerMetaPayload,
    freshly_planned: bool,
}

/// Mutable parent state shared by one multi-venue finalization invocation.
///
/// Keeping the WAL handle, encoded wrapper, row, and decoded execution state
/// together prevents orchestration helpers from accepting mismatched pieces
/// from different liquidations.
struct MultiVenueFinalizationContext<'a> {
    wal: &'a dyn WalStore,
    row: crate::persistance::LiqResultRecord,
    wrapper: LiqMetaWrapper,
    state: MultiVenueExecutionState,
}

impl<'a> MultiVenueFinalizationContext<'a> {
    fn new(
        wal: &'a dyn WalStore,
        row: crate::persistance::LiqResultRecord,
        wrapper: LiqMetaWrapper,
        state: MultiVenueExecutionState,
    ) -> Self {
        Self {
            wal,
            row,
            wrapper,
            state,
        }
    }
}

/// WAL orchestrator for a committed generic multi-venue execution plan.
///
/// It owns parent persistence, but delegates every venue side effect to the
/// amount-scoped adapter for exactly one persisted leg.
pub struct MultiVenueFinalizer {
    planner: IcpswapFirstPlanner,
    venues: Arc<VenueRegistry>,
    watchdog: Arc<dyn Watchdog>,
    recovery: Option<RecoverySweepRuntime>,
    payout_history: Option<Arc<dyn LedgerHistoryBackend>>,
}

impl MultiVenueFinalizer {
    pub fn new(
        adapters: Vec<Arc<dyn MultiVenueAdapter>>,
        planner_config: IcpswapFirstPlannerConfig,
    ) -> Result<Self, String> {
        let venues = Arc::new(VenueRegistry::new(adapters)?);
        let planner =
            IcpswapFirstPlanner::from_registry(venues.clone(), planner_config).map_err(|error| error.to_string())?;
        Ok(Self {
            planner,
            venues,
            watchdog: noop_watchdog(),
            recovery: None,
            payout_history: None,
        })
    }

    pub fn with_watchdog(mut self, watchdog: Arc<dyn Watchdog>) -> Self {
        self.watchdog = watchdog;
        self
    }

    /// Lets the planner bound venue quotes against a live oracle read instead of
    /// the prices recorded when the liquidation was detected.
    pub fn with_price_oracle(mut self, price_oracle: Arc<dyn PriceOracle>) -> Self {
        self.planner = self.planner.with_price_oracle(price_oracle);
        self
    }

    pub fn with_payout_history(mut self, history: Arc<dyn LedgerHistoryBackend>) -> Self {
        self.payout_history = Some(history);
        self
    }

    pub fn with_recovery_sweep(
        mut self,
        trader_transfers: Arc<dyn TransferActions + Send + Sync>,
        recovery_account: Account,
    ) -> Self {
        self.recovery = Some(RecoverySweepRuntime {
            trader_transfers,
            recovery_account,
        });
        self
    }

    async fn notify_operator_required_leg(&self, liquidation_id: &str, leg: &VenueLegState) {
        self.watchdog
            .notify(WatchdogEvent::OperatorRequired {
                execution_id: format!("{liquidation_id}:{}", leg.leg_id),
                venue: leg.venue_id.clone(),
                pending_step: "venue_reconciliation".to_string(),
                owner: leg.venue_id.clone(),
                details: leg
                    .last_error
                    .clone()
                    .unwrap_or_else(|| "venue leg requires operator reconciliation".to_string()),
            })
            .await;
    }

    /// Loads a committed plan or creates and atomically persists a new plan
    /// with every initialized leg before any adapter is allowed to advance.
    async fn load_or_commit_plan(
        &self,
        wal: &dyn WalStore,
        receipt: &ExecutionReceipt,
    ) -> Result<LoadedFinalization, FinalizerError> {
        let liquidation_id = liq_id_from_receipt(receipt)?;
        let mut row = wal_load(wal, &liquidation_id)
            .await?
            .ok_or_else(|| format!("missing WAL row for multi-venue liquidation {liquidation_id}"))?;
        let mut wrapper = decode_receipt_wrapper(&row)
            .map_err(unresumable_meta)?
            .ok_or_else(|| format!("missing receipt wrapper for multi-venue liquidation {liquidation_id}"))?;

        if wrapper.meta_v2.is_some() {
            let payload = {
                let meta = wrapper.meta_v2.as_ref().expect("meta_v2 checked above");
                // Committed state this binary cannot read is a code or config
                // mismatch, not a dead liquidation. Failing it here would drop a
                // row whose venue legs may still hold funds out of the queue,
                // so it is parked for an operator instead.
                meta.validate().map_err(unresumable_meta)?;
                meta.payload.clone()
            };
            return Ok(LoadedFinalization {
                row,
                wrapper,
                payload,
                freshly_planned: false,
            });
        }

        if wrapper.venue_execution.is_some()
            || !wrapper.meta.is_empty()
            || wrapper
                .finalizer_decision
                .as_ref()
                .is_some_and(|decision| matches!(decision.chosen.as_str(), "dex" | "cex" | "multi_venue"))
        {
            return Err(format!(
                "refusing to upgrade committed legacy execution for liquidation {liquidation_id} to meta_v2"
            )
            .into());
        }

        let payload = if let Some(result) = &receipt.liquidation_result
            && let Some(ledger) = recovery_ledger(&receipt.request, result)
        {
            let collateral = self.verified_trader_credit(receipt, result, ledger).await?;
            FinalizerMetaPayload::RecoverySweep(self.recovery_sweep(
                &liquidation_id,
                &collateral,
                "Lending paid tokens instead of shares",
            )?)
        } else {
            self.plan_swap(receipt, &liquidation_id, &wrapper, &row).await?
        };
        row.error_count = 0;

        // Saves the exact swap or recovery transfer before any money moves.
        wrapper.finalizer_decision = Some(match &payload {
            FinalizerMetaPayload::MultiVenueSwap(state) => decision_snapshot(state),
            FinalizerMetaPayload::RecoverySweep(state) => recovery_decision_snapshot(state),
        });
        self.persist_state(wal, &mut row, &mut wrapper, payload.clone())
            .await
            .map_err(|error| match (&payload, error) {
                (FinalizerMetaPayload::RecoverySweep(_), FinalizerError::Retryable(reason)) => {
                    FinalizerError::RecoveryPreparation(reason)
                }
                (_, error) => error,
            })?;

        Ok(LoadedFinalization {
            row,
            wrapper,
            payload,
            freshly_planned: true,
        })
    }

    /// Verifies the exact pool payment before moving unexpected tokens to Recovery.
    async fn verified_trader_credit(
        &self,
        receipt: &ExecutionReceipt,
        result: &LiquidationResult,
        ledger: Principal,
    ) -> Result<ChainTokenAmount, FinalizerError> {
        use FinalizerError::RecoveryPreparation;

        let trader = receipt.request.liquidation.receiver_address;
        if !self
            .recovery
            .as_ref()
            .is_some_and(|runtime| runtime.recovery_account.owner == trader)
        {
            return Err(RecoveryPreparation(
                "token receiver is not the configured Trader".into(),
            ));
        }
        let block = result
            .collateral_tx
            .tx_id
            .as_deref()
            .filter(|_| matches!(result.collateral_tx.status, TransferStatus::Success))
            .and_then(|id| ledger_block(id).ok())
            .ok_or_else(|| RecoveryPreparation("missing confirmed Trader payout block".into()))?;
        let history = self
            .payout_history
            .as_ref()
            .ok_or_else(|| RecoveryPreparation("missing Trader ledger history".into()))?;
        let entries = history
            .replicated_page(ledger, trader.into(), block.checked_add(1), 1)
            .await
            .map_err(RecoveryPreparation)?;
        let amount = &result.amounts.collateral_received;
        let pool = receipt.request.liquidation.collateral_pool_id;
        let transfer = entries.first().and_then(|entry| entry.transfer.as_ref());
        if !transfer.is_some_and(|(tx, _)| {
            tx.index == block
                && is_default_account(&tx.from, pool)
                && is_default_account(&tx.to, trader)
                && tx.amount == *amount
        }) {
            return Err(RecoveryPreparation(format!(
                "cannot verify Trader payout at block {block}"
            )));
        }
        Ok(ChainTokenAmount::from_raw(
            receipt.request.collateral_asset.clone(),
            amount.clone(),
        ))
    }

    async fn plan_swap(
        &self,
        receipt: &ExecutionReceipt,
        liquidation_id: &str,
        wrapper: &LiqMetaWrapper,
        row: &crate::persistance::LiqResultRecord,
    ) -> Result<FinalizerMetaPayload, FinalizerError> {
        let input = IcpswapFirstPlanInput::from_receipt(receipt)
            .map_err(|error| FinalizerError::Permanent(error.to_string()))?;

        // Commits recovery instead of quoting again once the retry period ends.
        let payload = if wrapper.route_search_expired(now_ts()) {
            let reason = format!(
                "Route search timed out after two hours. Last error: {}",
                row.last_error.as_deref().unwrap_or("no acceptable swap")
            );
            FinalizerMetaPayload::RecoverySweep(self.recovery_sweep(liquidation_id, &input.total_pay, &reason)?)
        } else {
            match self.planner.plan(&input, now_ts()).await {
                Ok(state) => FinalizerMetaPayload::MultiVenueSwap(state),
                Err(unroutable @ IcpswapFirstPlannerError::BelowVenueMinimum(_)) => {
                    FinalizerMetaPayload::RecoverySweep(self.recovery_sweep(
                        liquidation_id,
                        &input.total_pay,
                        &unroutable.to_string(),
                    )?)
                }
                Err(IcpswapFirstPlannerError::InvalidInput(error)) => {
                    return Err(FinalizerError::Permanent(error.to_string()));
                }
                Err(IcpswapFirstPlannerError::NoViableRoute(reason)) => {
                    return Err(FinalizerError::NoRoute(format!(
                        "no viable ICPSwap-first route: {reason}"
                    )));
                }
            }
        };

        Ok(payload)
    }

    /// Returns the transfer that moves collateral to the recovery account, when no swap may take it.
    /// Fails when the bot has no recovery account, or when the collateral has no recovery destination.
    fn recovery_sweep(
        &self,
        liquidation_id: &str,
        collateral: &ChainTokenAmount,
        reason: &str,
    ) -> Result<RecoverySweepState, FinalizerError> {
        let recovery = self
            .recovery
            .as_ref()
            .ok_or_else(|| FinalizerError::Permanent(format!("{reason}; recovery sweep is unavailable")))?;
        let destination = recovery_destination(&collateral.token, &recovery.recovery_account)?;
        // The transfer pays one ledger fee from the collateral.
        let fee = collateral.token.fee();
        let amount = crate::utils::nat_saturating_sub(&collateral.value, &fee);
        // Collateral that cannot pay its own fee does not move. Its sweep is complete when it is planned.
        let status = if amount == 0u8 {
            RecoverySweepStatus::Completed
        } else {
            RecoverySweepStatus::ReadyToSubmit
        };
        Ok(RecoverySweepState {
            liquidation_id: liquidation_id.to_string(),
            reason: reason.to_string(),
            amount: ChainTokenAmount::from_raw(collateral.token.clone(), amount),
            destination,
            status,
            txid: None,
            last_error: None,
        })
    }

    /// Persists the complete envelope after one transition. Only the supplied
    /// state changes; allocations remain frozen.
    async fn persist_state(
        &self,
        wal: &dyn WalStore,
        row: &mut crate::persistance::LiqResultRecord,
        wrapper: &mut LiqMetaWrapper,
        state: impl Into<FinalizerMetaPayload>,
    ) -> Result<(), FinalizerError> {
        set_meta_v2(wrapper, state)?;
        wrapper.no_route_since = None;
        wrapper.recovery_preparation_failures = 0;
        wrapper.last_retry_reason = None;
        Ok(self.persist_wrapper(wal, row, wrapper).await?)
    }

    /// The adapter registered for a venue id.
    pub(crate) fn venue_adapter(&self, venue_id: &str) -> Option<&dyn MultiVenueAdapter> {
        self.venues.adapter(venue_id)
    }

    /// The single point where a finalization envelope reaches the WAL. Callers
    /// stage their payload transition into `wrapper` first.
    pub(crate) async fn persist_wrapper(
        &self,
        wal: &dyn WalStore,
        row: &mut crate::persistance::LiqResultRecord,
        wrapper: &LiqMetaWrapper,
    ) -> Result<(), String> {
        row.updated_at = now_ts();
        encode_meta(row, wrapper)?;
        wal.upsert_result(row.clone())
            .await
            .map_err(|error| format!("failed to persist finalizer state for {}: {error}", row.id))
    }

    async fn finalize_recovery_sweep(
        &self,
        wal: &dyn WalStore,
        mut row: crate::persistance::LiqResultRecord,
        mut wrapper: LiqMetaWrapper,
        mut state: RecoverySweepState,
        freshly_planned: bool,
    ) -> Result<FinalizerResult, FinalizerError> {
        if state.status != RecoverySweepStatus::ReadyToSubmit {
            return Ok(recovery_result(&state));
        }

        // Only the invocation that durably wrote this transfer may submit it.
        // Any other reader — a later cycle, a restarted process, a cancelled
        // stage — cannot tell "never submitted" from "submitted with an unknown
        // outcome", so it hands the sweep to an operator rather than guessing.
        if !freshly_planned {
            return self
                .park_recovery_sweep(
                    wal,
                    &mut row,
                    &mut wrapper,
                    &mut state,
                    "recovery transfer was loaded from the WAL instead of being submitted by the invocation that planned it; verify the trader and recovery ledger balances before requeueing".to_string(),
                )
                .await;
        }

        let runtime = self.recovery.as_ref().ok_or_else(|| {
            FinalizerError::Permanent("committed recovery sweep has no configured runtime".to_string())
        })?;
        match runtime
            .trader_transfers
            .transfer(&state.amount.token, &state.destination, state.amount.value.clone())
            .await
        {
            Ok(txid) => {
                state.txid = Some(txid);
                state.status = RecoverySweepStatus::Completed;
                self.persist_state(wal, &mut row, &mut wrapper, state.clone()).await?;
                Ok(recovery_result(&state))
            }
            // A refusal and a lost answer both stop the sweep, but they cost an
            // operator very different amounts of work, so say which happened.
            // Never automatically repeat a transfer that may already have been
            // applied.
            Err(failure) => {
                let reason = match &failure {
                    TransferFailure::Rejected(error) => format!(
                        "the ledger refused the recovery transfer and moved nothing, so the trader balance is intact: {error}"
                    ),
                    TransferFailure::Ambiguous(error) => format!(
                        "the recovery transfer got no decided answer and may already have been applied: {error}; compare the trader and recovery ledger balances before requeueing"
                    ),
                };
                self.park_recovery_sweep(wal, &mut row, &mut wrapper, &mut state, reason)
                    .await
            }
        }
    }

    /// Records why a sweep cannot proceed automatically and escalates it. The
    /// transfer is never retried from this state without an operator.
    async fn park_recovery_sweep(
        &self,
        wal: &dyn WalStore,
        row: &mut crate::persistance::LiqResultRecord,
        wrapper: &mut LiqMetaWrapper,
        state: &mut RecoverySweepState,
        reason: String,
    ) -> Result<FinalizerResult, FinalizerError> {
        state.status = RecoverySweepStatus::OperatorRequired;
        state.last_error = Some(reason);
        self.persist_state(wal, row, wrapper, state.clone()).await?;
        self.notify_recovery_operator_required(state).await;
        Ok(recovery_result(state))
    }

    async fn notify_recovery_operator_required(&self, state: &RecoverySweepState) {
        self.watchdog
            .notify(WatchdogEvent::OperatorRequired {
                execution_id: format!("recovery-{}", state.liquidation_id),
                venue: "recovery".to_string(),
                pending_step: "recovery_transfer_reconciliation".to_string(),
                owner: "trader".to_string(),
                details: state
                    .last_error
                    .clone()
                    .unwrap_or_else(|| "recovery transfer requires reconciliation".to_string()),
            })
            .await;
    }

    /// Advances each runnable leg once in committed vector order and journals
    /// every transition before another venue is touched.
    async fn advance_legs(&self, context: &mut MultiVenueFinalizationContext<'_>) -> Result<(), FinalizerError> {
        let wal = context.wal;
        let row = &mut context.row;
        let wrapper = &mut context.wrapper;
        let state = &mut context.state;
        let mut retryable_errors = Vec::new();
        for index in 0..state.legs.len() {
            let current = state.legs[index].clone();
            let runnable = matches!(current.status, VenueLegStatus::Planned | VenueLegStatus::Running);
            if !runnable {
                continue;
            }

            let adapter = self.venues.adapter(&current.venue_id).ok_or_else(|| {
                FinalizerError::Permanent(format!(
                    "no adapter registered for committed venue `{}`",
                    current.venue_id
                ))
            })?;
            let checkpoint = ParentLegCheckpoint::new(wal, index, row, wrapper, state);
            let execution_result = adapter.advance(&current, &checkpoint).await;
            // Venue-local checkpoints may have committed several transitions
            // before the adapter returns, including when its final call fails.
            // Synchronize those durable snapshots before handling the result.
            let checkpointed = checkpoint.into_state();
            *row = checkpointed.row;
            *wrapper = checkpointed.wrapper;
            *state = checkpointed.execution;
            if let Some(failure) = checkpointed.permanent_failure {
                return Err(failure);
            }

            let progress = execution_result?;
            let retryable_error = progress.retryable_error.clone();
            let current = state.legs[index].clone();

            apply_progress(&mut state.legs[index], progress)
                .map_err(|error| FinalizerError::Permanent(error.to_string()))?;
            let advanced = &state.legs[index];
            if current.status != advanced.status || current.last_error != advanced.last_error {
                info!(
                    event = "multi_venue_leg_transition",
                    liquidation_id = %row.id,
                    strategy_id = %state.plan.strategy_id,
                    leg_id = %advanced.leg_id,
                    venue_id = %advanced.venue_id,
                    pay_amount = %advanced.request.pay_amount.value,
                    previous_status = ?current.status,
                    status = ?advanced.status,
                    last_error = ?advanced.last_error,
                    "Multi-venue leg advanced"
                );
            } else {
                debug!(
                    event = "multi_venue_leg_transition",
                    liquidation_id = %row.id,
                    strategy_id = %state.plan.strategy_id,
                    leg_id = %advanced.leg_id,
                    venue_id = %advanced.venue_id,
                    status = ?advanced.status,
                    "Multi-venue leg made internal progress"
                );
            }
            let previous_outcome = state.outcome.clone();
            state.outcome = derive_outcome(&state.legs);
            // The adapter's own checkpoints already journaled everything it
            // committed, so only rewrite the parent envelope when this
            // transition actually changed it. A waiting leg would otherwise
            // cost one fsync'd write per daemon tick.
            if current != state.legs[index] || previous_outcome != state.outcome {
                self.persist_state(wal, row, wrapper, state.clone()).await?;
            }

            // Alert only when entering the parked state. A direct retry of the
            // same committed row must not emit a duplicate notification.
            if current.status != VenueLegStatus::OperatorRequired
                && state.legs[index].status == VenueLegStatus::OperatorRequired
            {
                self.notify_operator_required_leg(&row.id, &state.legs[index]).await;
            }

            if state.legs[index].status != VenueLegStatus::FailedPermanent
                && let Some(error) = retryable_error
            {
                retryable_errors.push(format!(
                    "{} leg `{}`: {error}",
                    state.legs[index].venue_id, state.legs[index].leg_id
                ));
            }
        }

        state.outcome = derive_outcome(&state.legs);
        if retryable_errors.is_empty() {
            Ok(())
        } else {
            Err(FinalizerError::Retryable(retryable_errors.join("; ")))
        }
    }

    fn result_for_state(&self, state: &MultiVenueExecutionState) -> Result<FinalizerResult, FinalizerError> {
        match &state.outcome {
            MultiVenueExecutionOutcome::Running => Ok(FinalizerResult {
                swap_result: None,
                finalized: false,
                operator_required: false,
                swapper: Some("multi_venue".to_string()),
                reason: None,
                unswapped: None,
            }),
            MultiVenueExecutionOutcome::OperatorRequired { leg_ids } => Ok(FinalizerResult {
                swap_result: None,
                finalized: false,
                operator_required: true,
                swapper: Some("multi_venue".to_string()),
                reason: Some(format!("operator required for venue legs: {}", leg_ids.join(","))),
                unswapped: None,
            }),
            MultiVenueExecutionOutcome::PartialRecovered { failed_leg_ids } => {
                let failed_legs = failed_leg_ids
                    .iter()
                    .map(|leg_id| {
                        state
                            .legs
                            .iter()
                            .find(|leg| &leg.leg_id == leg_id)
                            .and_then(|leg| leg.last_error.as_deref())
                            .map(|error| format!("{leg_id}: {error}"))
                            .unwrap_or_else(|| leg_id.clone())
                    })
                    .collect::<Vec<_>>()
                    .join("; ");
                let context = format!("venue legs failed permanently: {failed_legs}");
                // Whatever the surviving legs produced is real money already in
                // the wallet. Reporting only the permanent failure would hand the
                // pipeline `swap_result: None`, dropping those proceeds out of
                // profit accounting and the analytics export for good. Fail hard
                // only when there is nothing to account for.
                // A route minimum alone is a bad-debt purchase the stage may
                // accept; any other failure is final.
                let only_floors = state
                    .legs
                    .iter()
                    .filter(|leg| leg.status == VenueLegStatus::FailedPermanent)
                    .all(|leg| leg.failure == Some(VenueLegFailure::BelowMinimum));
                match aggregate_completed_legs(state)? {
                    Some(swap_result) => Ok(FinalizerResult {
                        swap_result: Some(swap_result),
                        finalized: true,
                        operator_required: false,
                        swapper: Some("multi_venue".to_string()),
                        reason: Some(context),
                        unswapped: None,
                    }),
                    None if only_floors => Err(FinalizerError::BadDebtAmountFloor(context)),
                    None => Err(FinalizerError::Permanent(context)),
                }
            }
            MultiVenueExecutionOutcome::Completed | MultiVenueExecutionOutcome::Recovered => Ok(FinalizerResult {
                swap_result: aggregate_completed_legs(state)?,
                finalized: true,
                operator_required: false,
                swapper: Some("multi_venue".to_string()),
                reason: None,
                unswapped: None,
            }),
        }
    }
}

impl MultiVenueFinalizer {
    async fn finalize_multi_venue(
        &self,
        wal: &dyn WalStore,
        receipt: ExecutionReceipt,
    ) -> Result<FinalizerResult, FinalizerError> {
        let LoadedFinalization {
            row,
            wrapper,
            payload,
            freshly_planned,
        } = self.load_or_commit_plan(wal, &receipt).await?;
        match payload {
            FinalizerMetaPayload::MultiVenueSwap(state) => {
                let mut context = MultiVenueFinalizationContext::new(wal, row, wrapper, state);
                if let Err(error) = self.advance_legs(&mut context).await {
                    return Err(tag_custody_error(&context.state, error));
                }
                self.result_for_state(&context.state)
            }
            FinalizerMetaPayload::RecoverySweep(state) => {
                self.finalize_recovery_sweep(wal, row, wrapper, state, freshly_planned)
                    .await
            }
        }
    }
}

fn recovery_destination(token: &ChainToken, recovery: &Account) -> Result<ChainAccount, FinalizerError> {
    let ChainToken::Icp { ledger, .. } = token else {
        return Err(FinalizerError::Permanent(
            "automatic recovery sweep has no distinct destination for EVM collateral".to_string(),
        ));
    };
    if ledger.to_text() == ICP_LEDGER_PRINCIPAL {
        let subaccount = Subaccount(recovery.subaccount.unwrap_or([0; 32]));
        Ok(ChainAccount::IcpLedger(
            AccountIdentifier::new(&recovery.owner, &subaccount).to_hex(),
        ))
    } else {
        Ok(ChainAccount::Icp(*recovery))
    }
}

fn recovery_result(state: &RecoverySweepState) -> FinalizerResult {
    FinalizerResult {
        swap_result: None,
        finalized: state.status == RecoverySweepStatus::Completed,
        operator_required: state.status == RecoverySweepStatus::OperatorRequired,
        swapper: Some(RECOVERY_SWAPPER.to_string()),
        reason: Some(match (state.status, state.txid.as_ref()) {
            (RecoverySweepStatus::Completed, Some(txid)) => {
                format!("{} Collateral went to the recovery account (tx {txid}).", state.reason)
            }
            // Collateral at or below its own transfer fee stays in the trader account.
            (RecoverySweepStatus::Completed, None) => {
                format!(
                    "{} Collateral is at or below its transfer fee, so it stays in the trader account.",
                    state.reason
                )
            }
            (RecoverySweepStatus::OperatorRequired, _) => state
                .last_error
                .clone()
                .unwrap_or_else(|| "recovery sweep requires operator reconciliation".to_string()),
            (RecoverySweepStatus::ReadyToSubmit, _) => "unrouteable collateral recovery sweep is prepared".to_string(),
        }),
        unswapped: match (state.status, state.txid.as_ref()) {
            (RecoverySweepStatus::Completed, Some(_)) => Some(UnswappedCollateral::Recovered),
            (RecoverySweepStatus::Completed, None) => Some(UnswappedCollateral::Kept),
            _ => None,
        },
    }
}

/// One leg's actual side costs in receive-token units, at the prices its plan
/// used. A cost the plan did not price cannot be converted; it is logged and
/// stays visible in the execution's `side_costs`.
fn leg_side_cost_receive(leg: &VenueLegState, costs: &[SideCost]) -> Nat {
    let receive_decimals = leg.quote.conservative_receive.token.decimals();
    let mut total = Nat::from(0u8);
    for cost in costs {
        let Some(priced) = leg
            .quote
            .side_costs
            .iter()
            .find(|priced| priced.cost.symbol == cost.symbol)
        else {
            warn!(
                "[multi-venue] leg `{}` paid side cost `{}` in {} that its plan did not price",
                leg.leg_id, cost.label, cost.symbol
            );
            continue;
        };
        match priced.value_of(cost, receive_decimals) {
            Ok(value) => total += value,
            Err(error) => warn!(
                "[multi-venue] leg `{}` side cost `{}` could not be converted: {error}",
                leg.leg_id, cost.label
            ),
        }
    }
    total
}

/// Collects every completed leg's execution result and folds them into the one
/// swap shape the pipeline records. A completed leg with no result is a broken
/// invariant, not an empty aggregate.
fn aggregate_completed_legs(
    state: &MultiVenueExecutionState,
) -> Result<Option<crate::swappers::model::SwapExecution>, FinalizerError> {
    let completed_results = state
        .legs
        .iter()
        .filter(|leg| leg.status == VenueLegStatus::Completed)
        .map(|leg| {
            leg.result.clone().ok_or_else(|| {
                FinalizerError::Permanent(format!("completed venue leg `{}` has no execution result", leg.leg_id))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    aggregate_swap_executions(&state.legs, completed_results)
}

/// Projects completed venue legs into the pipeline's existing single execution
/// shape while preserving the committed venue-leg order for audit/export.
fn aggregate_swap_executions(
    legs: &[VenueLegState],
    executions: Vec<crate::swappers::model::SwapExecution>,
) -> Result<Option<crate::swappers::model::SwapExecution>, FinalizerError> {
    if executions.is_empty() {
        return Ok(None);
    }

    let first = executions.first().expect("non-empty executions").clone();
    if executions
        .iter()
        .any(|execution| execution.pay_asset != first.pay_asset || execution.receive_asset != first.receive_asset)
    {
        return Err(FinalizerError::Permanent(
            "completed venue legs use different asset pairs".to_string(),
        ));
    }

    let mut pay_amount = Nat::from(0u8);
    let mut receive_amount = Nat::from(0u8);
    let mut pay_weight = 0.0;
    let mut mid_notional = 0.0;
    let mut exec_notional = 0.0;
    let mut slippage_notional = 0.0;
    let mut quote_legs = Vec::new();
    let mut approval_count = None;
    let mut ts = 0;
    let mut side_costs = Vec::new();
    let mut side_cost_receive = Nat::from(0u8);

    for (leg, execution) in legs
        .iter()
        .filter(|leg| leg.status == VenueLegStatus::Completed)
        .zip(executions)
    {
        let weight = leg.request.pay_amount.to_f64();
        pay_amount += execution.pay_amount.clone();
        receive_amount += execution.receive_amount.clone();
        pay_weight += weight;
        mid_notional += execution.mid_price * weight;
        exec_notional += execution.exec_price * weight;
        slippage_notional += execution.realized_slippage_bps * weight;
        quote_legs.extend(execution.legs);
        if let Some(count) = execution.approval_count {
            approval_count = Some(approval_count.unwrap_or(0u32).saturating_add(count));
        }
        ts = ts.max(execution.ts);
        side_cost_receive += leg_side_cost_receive(leg, &execution.side_costs);
        side_costs.extend(execution.side_costs);
    }

    let weighted = |notional: f64| if pay_weight > 0.0 { notional / pay_weight } else { 0.0 };
    Ok(Some(crate::swappers::model::SwapExecution {
        swap_id: first.swap_id,
        request_id: first.request_id,
        status: "completed".to_string(),
        pay_asset: first.pay_asset,
        pay_amount,
        receive_asset: first.receive_asset,
        receive_amount,
        mid_price: weighted(mid_notional),
        exec_price: weighted(exec_notional),
        realized_slippage_bps: weighted(slippage_notional),
        legs: quote_legs,
        approval_count,
        ts,
        side_cost_receive: (!side_costs.is_empty()).then_some(side_cost_receive),
        side_costs,
    }))
}

/// Marks committed state this binary cannot interpret — an unknown payload
/// kind, an unreadable envelope, or a version from a newer build.
///
/// This is a code or config mismatch, not a dead liquidation. Left unmarked it
/// would be retryable, which spends the row's budget on a decode that can
/// never succeed and then fails it permanently, dropping a row whose venue legs
/// may still hold funds out of the queue. Parking keeps it visible instead.
fn unresumable_meta(error: impl std::fmt::Display) -> FinalizerError {
    FinalizerError::Unresumable(format!(
        "committed finalizer state cannot be read by this build: {error}"
    ))
}

#[async_trait]
impl Finalizer for MultiVenueFinalizer {
    async fn finalize(
        &self,
        wal: &dyn WalStore,
        receipt: ExecutionReceipt,
    ) -> Result<FinalizerResult, FinalizerError> {
        self.finalize_inner(wal, receipt).await
    }
}

impl MultiVenueFinalizer {
    async fn finalize_inner(
        &self,
        wal: &dyn WalStore,
        receipt: ExecutionReceipt,
    ) -> Result<FinalizerResult, FinalizerError> {
        if receipt.request.swap_args.is_none() {
            return Err(FinalizerError::Permanent("receipt has no swap request".to_string()));
        }

        let liquidation_id = liq_id_from_receipt(&receipt)?;
        let row = wal_load(wal, &liquidation_id)
            .await?
            .ok_or_else(|| format!("missing WAL row for liquidation {liquidation_id}"))?;
        let wrapper = decode_receipt_wrapper(&row)
            .map_err(unresumable_meta)?
            .ok_or_else(|| format!("missing receipt wrapper for liquidation {liquidation_id}"))?;

        // Routing precedence is deliberately based only on durable state. A
        // row is never upgraded or sent through a different venue after any
        // execution path has been committed.
        if wrapper.meta_v2.is_some() {
            return self.finalize_multi_venue(wal, receipt).await;
        }
        if wrapper.venue_execution.is_some()
            || !wrapper.meta.is_empty()
            || wrapper
                .finalizer_decision
                .as_ref()
                .is_some_and(|decision| matches!(decision.chosen.as_str(), "dex" | "cex"))
        {
            return Err(FinalizerError::Permanent(format!(
                "legacy execution state is not supported for liquidation {liquidation_id}"
            )));
        }

        self.finalize_multi_venue(wal, receipt).await
    }
}

/// Marks a retryable failure raised while a leg has already begun executing.
///
/// A leg that is past `Planned` may have moved funds to a pool subaccount or an
/// exchange. Failing such a row permanently once the retry budget runs out
/// removes it from the runnable queue forever, so the custody would never be
/// reconciled by anything. Tagging it routes budget exhaustion to an operator
/// park instead, which stays visible and can be requeued.
///
/// A permanent decision is more specific than "a leg is running", so it keeps
/// its kind, as does an error already tagged for custody.
fn tag_custody_error(state: &MultiVenueExecutionState, error: FinalizerError) -> FinalizerError {
    let holds_custody = state
        .legs
        .iter()
        .any(|leg| matches!(leg.status, VenueLegStatus::Running | VenueLegStatus::OperatorRequired));
    match error {
        FinalizerError::Retryable(message)
        | FinalizerError::RecoveryPreparation(message)
        | FinalizerError::NoRoute(message)
        | FinalizerError::Unresumable(message)
        | FinalizerError::BadDebtAmountFloor(message)
            if holds_custody =>
        {
            FinalizerError::VenueCustody(message)
        }
        other => other,
    }
}

pub(super) fn apply_progress(leg: &mut VenueLegState, progress: VenueLegProgress) -> Result<(), String> {
    if progress.execution.venue != leg.venue_id {
        return Err(format!(
            "adapter returned venue `{}` for committed leg `{}` at venue `{}`",
            progress.execution.venue, leg.leg_id, leg.venue_id
        ));
    }
    leg.execution = progress.execution;
    leg.status = progress.status;
    leg.result = progress.result;
    leg.last_error = progress.last_error;
    leg.failure = progress.failure;
    Ok(())
}

pub(crate) fn derive_outcome(legs: &[VenueLegState]) -> MultiVenueExecutionOutcome {
    // A runnable leg outranks a parked one. `OperatorRequired` drops the row out
    // of the pending queue, so reporting it while a sibling still has an open
    // order would leave that leg with nothing polling it until a human requeues
    // the row. The operator alert fires on the leg's own transition, not here,
    // so deferring the parked outcome until nothing is runnable costs no
    // alerting latency and strands no in-flight funds.
    if legs
        .iter()
        .any(|leg| matches!(leg.status, VenueLegStatus::Planned | VenueLegStatus::Running))
    {
        return MultiVenueExecutionOutcome::Running;
    }

    let operator_leg_ids = legs
        .iter()
        .filter(|leg| leg.status == VenueLegStatus::OperatorRequired)
        .map(|leg| leg.leg_id.clone())
        .collect::<Vec<_>>();
    if !operator_leg_ids.is_empty() {
        return MultiVenueExecutionOutcome::OperatorRequired {
            leg_ids: operator_leg_ids,
        };
    }

    let failed_leg_ids = legs
        .iter()
        .filter(|leg| leg.status == VenueLegStatus::FailedPermanent)
        .map(|leg| leg.leg_id.clone())
        .collect::<Vec<_>>();
    if !failed_leg_ids.is_empty() {
        return MultiVenueExecutionOutcome::PartialRecovered { failed_leg_ids };
    }

    if legs.iter().any(|leg| leg.status == VenueLegStatus::Recovered) {
        MultiVenueExecutionOutcome::Recovered
    } else {
        MultiVenueExecutionOutcome::Completed
    }
}

pub(crate) fn set_meta_v2(
    wrapper: &mut LiqMetaWrapper,
    state: impl Into<FinalizerMetaPayload>,
) -> Result<(), FinalizerError> {
    let meta = FinalizerMetaV2 {
        version: FINALIZER_META_V2_VERSION,
        payload: state.into(),
    };
    meta.validate()
        .map_err(|error| FinalizerError::Permanent(error.to_string()))?;
    wrapper.meta_v2 = Some(meta);
    Ok(())
}

fn recovery_decision_snapshot(state: &RecoverySweepState) -> FinalizerDecisionSnapshot {
    FinalizerDecisionSnapshot {
        mode: "recovery".to_string(),
        chosen: "recovery".to_string(),
        reason: state.reason.clone(),
        min_required_bps: 0.0,
        dex_preview_gross_bps: None,
        dex_preview_net_bps: None,
        cex_preview_gross_bps: None,
        cex_preview_net_bps: None,
        ts: now_ts(),
        multi_venue_allocation: None,
    }
}

fn decision_snapshot(state: &MultiVenueExecutionState) -> FinalizerDecisionSnapshot {
    FinalizerDecisionSnapshot {
        mode: "multi_venue".to_string(),
        chosen: "multi_venue".to_string(),
        reason: format!("{} allocation committed", state.plan.strategy_id),
        // Prefer the floor that was actually enforced; rows planned before that
        // field existed only carry the unsigned one.
        min_required_bps: state
            .plan
            .enforced_min_net_edge_bps
            .map_or_else(|| f64::from(state.plan.min_net_edge_bps), f64::from),
        dex_preview_gross_bps: None,
        dex_preview_net_bps: None,
        cex_preview_gross_bps: None,
        cex_preview_net_bps: None,
        ts: state.plan.quoted_at,
        multi_venue_allocation: Some(MultiVenueAllocationSnapshot {
            strategy_id: state.plan.strategy_id.clone(),
            total_pay: state.plan.total_pay.clone(),
            allocations: state
                .legs
                .iter()
                .map(|leg| VenueAllocationSnapshot {
                    leg_id: leg.leg_id.clone(),
                    venue_id: leg.venue_id.clone(),
                    pay_amount: leg.request.pay_amount.clone(),
                    estimated_receive: leg.quote.estimated_receive.clone(),
                    conservative_receive: leg.quote.conservative_receive.clone(),
                    estimated_price_impact_bps: Some(leg.quote.estimated_price_impact_bps),
                    route_id: leg.quote.route_id.clone(),
                })
                .collect(),
            estimated_receive: state.plan.estimated_receive.clone(),
            conservative_receive: state.plan.conservative_receive.clone(),
            combined_net_edge_bps: state.plan.combined_net_edge_bps,
            reason: state.plan.allocation_reason.clone(),
        }),
    }
}

#[cfg(test)]
mod side_cost_tests {
    use super::*;
    use crate::persistance::{PricedSideCost, VenueExecutionState, VenueLegQuote};
    use crate::swappers::model::SwapRequest;
    use candid::Principal;

    const RAY: u128 = 1_000_000_000_000_000_000_000_000_000;

    fn ckusdc() -> ChainToken {
        ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ckUSDC".to_string(),
            decimals: 6,
            fee: Nat::from(10_000u64),
        }
    }

    fn gas(wei: u64) -> SideCost {
        SideCost::new("ETH gas for the USDC helper deposit", "ETH", 18, Nat::from(wei))
    }

    fn leg_with_planned_gas() -> VenueLegState {
        let amount = ChainTokenAmount::from_raw(ckusdc(), Nat::from(1_000_000u64));
        VenueLegState {
            leg_id: "mexc-0".to_string(),
            venue_id: "mexc".to_string(),
            request: SwapRequest {
                pay_asset: ckusdc().asset_id(),
                pay_amount: amount.clone(),
                receive_asset: ckusdc().asset_id(),
                receive_address: None,
                max_slippage_bps: None,
                venue_hint: None,
            },
            quote: VenueLegQuote {
                pay_amount: amount.clone(),
                estimated_receive: amount.clone(),
                conservative_receive: amount,
                estimated_price_impact_bps: 0.0,
                route_id: "mexc".to_string(),
                // Planned at $3,000 per ETH and $1 per ckUSDC.
                side_costs: vec![PricedSideCost {
                    cost: gas(1_000_000_000_000_000),
                    cost_price_ray: Nat::from(3_000 * RAY),
                    receive_price_ray: Nat::from(RAY),
                    receive_equivalent: Nat::from(3_000_000u64),
                }],
            },
            execution: VenueExecutionState {
                venue: "mexc".to_string(),
                state: serde_json::json!({}),
            },
            status: VenueLegStatus::Completed,
            result: None,
            last_error: None,
            failure: None,
        }
    }

    /// Audit L10: the cost a leg actually paid converts at the prices its
    /// plan used, so the outcome compares with the plan.
    #[test]
    fn actual_side_costs_convert_at_the_planned_prices() {
        // Half the planned gas was used: 0.0005 ETH at $3,000 is 1.5 ckUSDC.
        let converted = leg_side_cost_receive(&leg_with_planned_gas(), &[gas(500_000_000_000_000)]);
        assert_eq!(converted, Nat::from(1_500_000u64));
    }

    #[test]
    fn a_side_cost_the_plan_never_priced_is_not_guessed() {
        let cycles = SideCost::new("cycles", "CYCLES", 12, Nat::from(1u8));
        assert_eq!(
            leg_side_cost_receive(&leg_with_planned_gas(), &[cycles]),
            Nat::from(0u8)
        );
    }
}
