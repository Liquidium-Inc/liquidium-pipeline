//! Operator actions on parked rows: list a row's open questions, write an
//! answer and release a parked leg. The finalize stage does not read parked
//! rows, so an action and a finalize cycle never write the same row together.
use std::sync::Arc;

use async_trait::async_trait;
use candid::Nat;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
use tracing::info;

use crate::finalizers::multi_venue::{MultiVenueFinalizer, derive_outcome, set_meta_v2};
use crate::liquidation::supply_service::{SupplyCommand, SupplyError, SupplyOperation, SupplyOperations};
use crate::{
    finalizers::multi_venue::MultiVenueAdapter,
    liquidation::collateral_payout_utils::CollateralPayoutError,
    operator::{OperatorConsole, ReconcileAction, ReconcileRequest},
    outbound::driver::OperatorDecision,
    persistance::{
        FinalizerMetaPayload, LiqMetaWrapper, LiqResultRecord, MultiVenueExecutionState, OpenWithdraw, ResultStatus,
        VenueLegStatus, WalStore,
    },
    stages::executor::ExecutionStatus,
    wal::{decode_receipt_wrapper, wal_load},
};

pub struct OperatorDesk {
    wal: Arc<dyn WalStore>,
    finalizer: Arc<MultiVenueFinalizer>,
    lock: tokio::sync::Mutex<()>,
    supply: Option<Arc<SupplyOperations>>,
}

impl OperatorDesk {
    pub fn with_supply(mut self, operations: Arc<SupplyOperations>) -> Self {
        self.supply = Some(operations);
        self
    }
    pub fn new(wal: Arc<dyn WalStore>, finalizer: Arc<MultiVenueFinalizer>) -> Self {
        Self {
            wal,
            finalizer,
            lock: tokio::sync::Mutex::new(()),
            supply: None,
        }
    }
}

#[async_trait]
impl OperatorConsole for OperatorDesk {
    async fn supply(&self, command: SupplyCommand) -> Result<SupplyOperation, SupplyError> {
        match &self.supply {
            Some(operations) => operations.command(command).await,
            None => Err(SupplyError::Unavailable(
                "supply operations are not configured".into(),
            )),
        }
    }

    async fn supply_history(&self, tracked_ids: Vec<String>) -> Result<Vec<SupplyOperation>, SupplyError> {
        let operations = self
            .supply
            .as_ref()
            .ok_or_else(|| SupplyError::Unavailable("supply operations are not configured".into()))?;
        operations.history(&tracked_ids)
    }

    async fn reconcile(&self, request: ReconcileRequest) -> Result<String, String> {
        // One action at a time, so two operators cannot release one leg twice.
        let _guard = self.lock.lock().await;
        let pool = if let Some(row) = wal_load(self.wal.as_ref(), &request.liq_id).await?
            && row.status == ResultStatus::OperatorRequired
            && let Some(meta) = decode_receipt_wrapper(&row)?
            && let Some(holding) = meta.share_holding
        {
            Some(holding.pool)
        } else {
            None
        };
        let _pool_guard = match pool {
            Some(pool) => Some(crate::liquidation::supply_lock::acquire(pool).await),
            None => None,
        };
        if let ReconcileAction::Answer(OperatorDecision::Landed { receipt }) = &request.action
            && request.leg_id.is_none()
            && pool.is_some()
            && let Some(row) = wal_load(self.wal.as_ref(), &request.liq_id).await?
            && row.status == ResultStatus::OperatorRequired
            && let Some(meta) = decode_receipt_wrapper(&row)?
            && let Some(holding) = meta.share_holding
            && let Some(OpenWithdraw::Accepted {
                outflow_id,
                amount,
                after_index,
                ..
            }) = holding.open
        {
            drop(_pool_guard);
            let service = self.supply.as_ref().ok_or("supply operations unavailable")?;
            let block = receipt.parse::<u64>().map_err(|_| "expected a ledger block")?;
            let query = crate::liquidation::withdrawal_payout::PayoutQuery::for_withdrawal(
                meta.receipt.request.collateral_asset.clone(),
                holding.pool,
                service.payout_destination(&meta.receipt.request),
                outflow_id,
                after_index,
                &amount,
            );
            if !service.settle_withdrawal(&query, Some(block)).await? {
                return Err("ledger block does not prove the accepted payout".into());
            }
            return Ok(format!("settled payout in block {block}"));
        }
        self.finalizer
            .reconcile_with_supply(self.wal.as_ref(), &request, self.supply.as_deref())
            .await
    }
}

impl MultiVenueFinalizer {
    /// Shows a row, or releases a parked row or leg after any required answer.
    /// Queues released work for a later finalize cycle.
    pub async fn reconcile(&self, wal: &dyn WalStore, request: &ReconcileRequest) -> Result<String, String> {
        self.reconcile_with_supply(wal, request, None).await
    }

    async fn reconcile_with_supply(
        &self,
        wal: &dyn WalStore,
        request: &ReconcileRequest,
        supply: Option<&SupplyOperations>,
    ) -> Result<String, String> {
        let mut row = wal_load(wal, &request.liq_id)
            .await?
            .ok_or_else(|| format!("no WAL row {}", request.liq_id))?;
        let mut wrapper =
            decode_receipt_wrapper(&row)?.ok_or_else(|| format!("row {} has no receipt wrapper", row.id))?;
        if wrapper.meta_v2.is_none()
            && let Some(report) = self
                .reconcile_share_row(wal, &mut row, &mut wrapper, request, supply)
                .await?
        {
            return Ok(report);
        }
        if wrapper.meta_v2.is_none() && wrapper.venue_execution.is_none() && wrapper.meta.is_empty() {
            let mut report = format!("row {}: {:?}\n", row.id, row.status);
            if let Some(error) = &row.last_error {
                report.push_str(&format!("  last error: {error}\n"));
            }
            report.push_str("  no plan is saved: --release queues the row again\n");
            if matches!(request.action, ReconcileAction::Show) {
                return Ok(report);
            }
            if row.status != ResultStatus::OperatorRequired {
                return Err(format!("row {} is {:?}, not parked", row.id, row.status));
            }
            if request.leg_id.is_some() || !matches!(request.action, ReconcileAction::Release) {
                return Err(format!(
                    "row {} has no open leg or question; use --release without --leg",
                    row.id
                ));
            }
            requeue(&mut row, &mut wrapper);
            self.persist_wrapper(wal, &mut row, &wrapper).await?;
            info!(liquidation_id = %row.id, "Operator released a row without a plan");
            return Ok(format!("{report}released row {}; it is queued again\n", row.id));
        }
        let mut state = match wrapper.meta_v2.as_ref().map(|meta| &meta.payload) {
            Some(FinalizerMetaPayload::MultiVenueSwap(state)) => state.clone(),
            _ => {
                return Err(format!(
                    "row {} has no multi-venue swap state; reconcile works on those rows only",
                    row.id
                ));
            }
        };
        let mut report = self.describe(&row.id, row.status, row.last_error.as_deref(), &state);
        append_closed_payouts(&mut report, &wrapper);
        let answer = match &request.action {
            ReconcileAction::ClosePayout(_) => return Err("expected a parked share payout".into()),
            ReconcileAction::Show => return Ok(report),
            ReconcileAction::Release => None,
            ReconcileAction::Answer(answer) => Some(answer),
        };
        if row.status != ResultStatus::OperatorRequired {
            return Err(format!("row {} is {:?}, not parked", row.id, row.status));
        }

        // A budget parks the row while its legs still run. A release then
        // queues the whole row again.
        if !has_parked_leg(&state) && answer.is_none() && request.leg_id.is_none() {
            requeue(&mut row, &mut wrapper);
            self.persist_wrapper(wal, &mut row, &wrapper).await?;
            info!(liquidation_id = %row.id, "Operator released a parked row");
            return Ok(format!("{report}released row {}; it is queued again\n", row.id));
        }

        let index = parked_leg_index(&state, request.leg_id.as_deref())?;
        let leg_id = state.legs[index].leg_id.clone();
        let adapter = self.operator_adapter(&state.legs[index].venue_id)?;
        let execution = adapter.operator_release(&state.legs[index], answer)?;
        state.legs[index].execution = execution;
        state.legs[index].status = VenueLegStatus::Running;
        state.outcome = derive_outcome(&state.legs);
        set_meta_v2(&mut wrapper, state).map_err(|error| error.to_string())?;
        requeue(&mut row, &mut wrapper);
        self.persist_wrapper(wal, &mut row, &wrapper).await?;
        info!(
            liquidation_id = %row.id,
            leg_id = %leg_id,
            action = ?request.action,
            "Operator released a parked leg"
        );
        Ok(format!(
            "{report}released leg {leg_id}; row {} is queued again\n",
            row.id
        ))
    }

    /// Shows or releases a parked row of the share payout, which has no swap state yet.
    /// Leaves verified token recovery to the ordinary retry path.
    async fn reconcile_share_row(
        &self,
        wal: &dyn WalStore,
        row: &mut LiqResultRecord,
        wrapper: &mut LiqMetaWrapper,
        request: &ReconcileRequest,
        supply: Option<&SupplyOperations>,
    ) -> Result<Option<String>, String> {
        if wrapper
            .share_holding
            .as_ref()
            .is_some_and(|holding| holding.released_at.is_some() || holding.shortfall_since.is_some())
        {
            return Ok(None);
        }
        if wrapper.share_holding.is_none()
            && wrapper.last_retry_reason == Some(crate::persistance::FinalizerRetryReason::RecoveryPreparation)
            && wrapper.receipt.liquidation_result.as_ref().is_some_and(|result| {
                crate::liquidation::collateral_payout_utils::recovery_ledger(&wrapper.receipt.request, result).is_some()
            })
        {
            return Ok(None);
        }
        let is_show = matches!(request.action, ReconcileAction::Show);
        let mismatch = payout_mismatch_refusal(
            &row.id,
            &wrapper.receipt.status,
            wrapper.receipt.request.liquidation.receiver_address,
        );
        if wrapper.receipt.request.liquidation.collateral_share_receiver.is_none() {
            // Shares that nobody asked for are a mismatch too, on a row without a share request.
            return match mismatch {
                Some(refusal) if !is_show => Err(refusal),
                _ => Ok(None),
            };
        }
        let mut report = share_row_report(row, wrapper);
        if let Some(refusal) = &mismatch {
            report.push_str(&format!("  {refusal}\n"));
        }
        if is_show {
            return Ok(Some(report));
        }
        // A release would send the row to a swap that fails for good, and the tokens may not be in the swap account.
        if let Some(refusal) = mismatch {
            return Err(refusal);
        }
        if row.status != ResultStatus::OperatorRequired {
            return Err(format!("row {} is {:?}, not parked", row.id, row.status));
        }
        let prior = row.clone();
        let released_to = match wrapper.share_holding.as_mut() {
            Some(holding) if matches!(request.action, ReconcileAction::ClosePayout(_)) => {
                let ReconcileAction::ClosePayout(reason) = &request.action else {
                    unreachable!()
                };
                if reason.trim().is_empty() || request.leg_id.is_some() {
                    return Err("provide a reason for closing the share payout".into());
                }
                let Some(OpenWithdraw::Accepted {
                    outflow_id,
                    amount,
                    after_index,
                    ..
                }) = holding.open.take()
                else {
                    return Err("expected an accepted withdrawal".into());
                };
                holding.unresolved_payouts.push(crate::persistance::ClosedPayout {
                    outflow_id,
                    amount,
                    after_index,
                    reason: reason.clone(),
                });
                let rest = holding.remaining();
                let fee = wrapper.receipt.request.collateral_asset.fee();
                if holding.arrived == 0u8 && rest <= crate::stages::share_withdraw_watcher::withdrawal_threshold(fee) {
                    holding.written_off += rest;
                    holding.released_at = Some(crate::utils::now_ts());
                    row.status = ResultStatus::FailedPermanent;
                } else {
                    holding.next_try_at = 0;
                    row.status = ResultStatus::HeldAsShares;
                }
                "payout closed without credit"
            }
            Some(holding) => {
                let accepted = if let (
                    Some(OpenWithdraw::Submitting {
                        amount,
                        expiry_timestamp,
                        ..
                    }),
                    ReconcileAction::Answer(OperatorDecision::Landed { receipt }),
                ) = (&holding.open, &request.action)
                {
                    let service = supply.ok_or("withdrawal verification unavailable")?;
                    let attempt = crate::liquidation::supply_service::WithdrawalAttempt {
                        id: holding
                            .withdrawal_ingress
                            .as_ref()
                            .ok_or("missing withdrawal request ID")?,
                        key: crate::liquidation::supply_reservations::SupplyPositionKey {
                            profile: holding.profile,
                            pool: holding.pool,
                        },
                        destination: service.payout_destination(&wrapper.receipt.request),
                        amount,
                        shares_before: None,
                        token: None,
                        expiry: *expiry_timestamp,
                    };
                    let destination = attempt.destination;
                    let verified = service.landed_withdrawal(attempt, receipt).await?;
                    holding.record_withdrawal(
                        &verified,
                        &wrapper.receipt.request.collateral_asset,
                        destination,
                        crate::utils::now_ts(),
                    )?;
                    Some(verified)
                } else {
                    None
                };
                let release = share_release(
                    &row.id,
                    holding.open.as_ref(),
                    &request.action,
                    accepted,
                    crate::utils::now_ts(),
                )?;
                if release.rest_is_absent {
                    if holding.arrived == 0u8
                        && (wrapper.receipt.request.swap_args.is_none() || holding.net_withdrawals() == 0u8)
                    {
                        return Err(format!("row {} has no withdrawal budget to swap", row.id));
                    }
                    let rest = holding.remaining();
                    holding.written_off += rest;
                }
                if matches!(request.action, ReconcileAction::Release)
                    && holding.open.is_none()
                    && holding.earmarked_shares.is_none()
                    && holding.withdrawn == 0u8
                {
                    // Restarts attribution at the liquidation timestamp without changing the holding age.
                    holding.share_event_cursor = None;
                }
                holding.open = match release.open {
                    Some(OpenWithdraw::Accepted { .. })
                        if wrapper.receipt.request.swap_args.is_some() && !holding.withdrawals.is_empty() =>
                    {
                        None
                    }
                    open => open,
                };
                holding.next_try_at = 0;
                holding.last_note = None;
                row.status = ResultStatus::HeldAsShares;
                row.error_count = 0;
                row.attempt = 0;
                clear_retry_state(wrapper);
                "the share withdraw step"
            }
            None if matches!(request.action, ReconcileAction::Release) => {
                requeue(row, wrapper);
                "the swap"
            }
            None => return Err(format!("row {} has no open question; use --release", row.id)),
        };
        row.last_error = None;
        row.updated_at = crate::utils::now_ts();
        crate::wal::encode_meta(row, wrapper)?;
        wal.save_holding(&prior, row, None)
            .await
            .map_err(|error| error.to_string())?;
        info!(liquidation_id = %row.id, action = ?request.action, "Operator released a parked share row");
        Ok(Some(format!("{report}released row {} to {released_to}\n", row.id)))
    }

    fn operator_adapter(&self, venue_id: &str) -> Result<&dyn MultiVenueAdapter, String> {
        self.venue_adapter(venue_id)
            .ok_or_else(|| format!("no adapter for venue `{venue_id}`"))
    }

    fn describe(
        &self,
        id: &str,
        status: ResultStatus,
        last_error: Option<&str>,
        state: &MultiVenueExecutionState,
    ) -> String {
        let mut lines = vec![format!("row {id}: {status:?}")];
        if let Some(error) = last_error {
            lines.push(format!("  last error: {error}"));
        }
        if status == ResultStatus::OperatorRequired && !has_parked_leg(state) {
            lines.push("  no leg is parked: --release queues the row again".to_string());
        }
        for leg in &state.legs {
            lines.push(format!("  leg {} at {}: {:?}", leg.leg_id, leg.venue_id, leg.status));
            if let Some(error) = &leg.last_error {
                lines.push(format!("    last error: {error}"));
            }
            if leg.status != VenueLegStatus::OperatorRequired {
                continue;
            }
            let questions = self
                .operator_adapter(&leg.venue_id)
                .and_then(|adapter| adapter.operator_questions(leg));
            match questions {
                Ok(questions) if questions.is_empty() => {
                    lines.push("    no open question: --release lets the leg check again".to_string());
                }
                Ok(questions) => {
                    lines.extend(
                        questions
                            .into_iter()
                            .map(|question| format!("    question: {}", question.detail)),
                    );
                }
                Err(error) => lines.push(format!("    questions unavailable: {error}")),
            }
        }
        lines.push(String::new());
        lines.join("\n")
    }
}

/// Explains where to check for collateral when the requested payout differs from the receipt.
fn payout_mismatch_refusal(row_id: &str, status: &ExecutionStatus, receiver: candid::Principal) -> Option<String> {
    let ExecutionStatus::CollateralPayoutMismatch(mismatch) = status else {
        return None;
    };
    let where_to_look = match mismatch {
        CollateralPayoutError::MissingShareProfile => {
            format!("Check the requested token receiver {receiver} for a payment.")
        }
        CollateralPayoutError::WrongProfile { requested, credited } => format!(
            "Shares may be credited to profile {credited}, not to the requested profile {requested}. \
             Check the requested token receiver {receiver} separately."
        ),
        CollateralPayoutError::SharesNotRequested => {
            "Shares were credited, but the request did not ask for shares, so tokens may not have arrived.".to_string()
        }
    };
    Some(format!(
        "row {row_id} cannot be released: {mismatch}. {where_to_look} \
         Check the accounts and the profile on chain before any manual action."
    ))
}

fn share_row_report(row: &LiqResultRecord, wrapper: &LiqMetaWrapper) -> String {
    let token = &wrapper.receipt.request.collateral_asset;
    let shown = |amount: &Nat| ChainTokenAmount::from_raw(token.clone(), amount.clone()).formatted();
    let mut lines = vec![format!("row {}: {:?}", row.id, row.status)];
    if let Some(error) = &row.last_error {
        lines.push(format!("  last error: {error}"));
    }
    match &wrapper.share_holding {
        Some(holding) => {
            lines.push(format!(
                "  collateral held as shares in pool {} by profile {}",
                holding.pool, holding.profile
            ));
            lines.push(format!(
                "  seized {} | withdrawn {} | arrived {} | still held {}",
                shown(&holding.seized),
                shown(&holding.withdrawn),
                shown(&holding.arrived),
                shown(&holding.remaining())
            ));
            lines.push(match &holding.open {
                Some(OpenWithdraw::Submitting { amount, .. }) => format!(
                    "  a withdraw of {} has an unknown outcome: answer --landed <withdraw id> if it ran, or --absent if it did not",
                    shown(amount)
                ),
                Some(OpenWithdraw::Accepted { outflow_id, amount, .. }) => format!(
                    "  withdraw {outflow_id} of {} waits for its payout: --landed <block> checks a payout, --release waits again, --close-payout <reason> closes without credit",
                    shown(amount)
                ),
                None if wrapper.receipt.request.swap_args.is_some() => format!(
                    "  --release resumes withdrawals. If the position is empty, --absent releases the accepted budget {} subject to available Trader funds.",
                    shown(&holding.net_withdrawals())
                ),
                None => "  --release resumes withdrawals. If the position is empty, --absent writes off the rest after a payout.".to_string(),
            });
        }
        None => {
            lines.push(format!(
                "  check the requested token receiver {} for collateral",
                wrapper.receipt.request.liquidation.receiver_address
            ));
            if wrapper.receipt.request.swap_args.is_some() {
                lines.push("  swaps spend collateral from Trader".to_string());
            }
        }
    }
    lines.push(String::new());
    let mut report = lines.join("\n");
    append_closed_payouts(&mut report, wrapper);
    report
}

fn append_closed_payouts(report: &mut String, wrapper: &LiqMetaWrapper) {
    let Some(holding) = &wrapper.share_holding else { return };
    let token = &wrapper.receipt.request.collateral_asset;
    for payout in &holding.unresolved_payouts {
        let amount = ChainTokenAmount::from_raw(token.clone(), payout.amount.clone()).formatted();
        report.push_str(&format!(
            "  closed payout {} of {amount} without credit: {:?}\n",
            payout.outflow_id, payout.reason
        ));
    }
}

/// The result of an operator action on the open withdraw of a parked share row.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ShareRelease {
    /// The open withdraw after the action.
    open: Option<OpenWithdraw>,
    /// True when the row stops waiting for the amount that is still held.
    rest_is_absent: bool,
}

/// Returns the new state of a parked share row after an operator action, or an error when the action does not fit.
/// It changes nothing. Thus a refused action leaves the row as it is.
fn share_release(
    row_id: &str,
    open: Option<&OpenWithdraw>,
    action: &ReconcileAction,
    accepted: Option<crate::liquidation::share_position_adapter::WithdrawAccepted>,
    now: i64,
) -> Result<ShareRelease, String> {
    match (open, action) {
        // Counts only the verified debit when Lending caps the request.
        (
            Some(OpenWithdraw::Submitting { after_index, .. }),
            ReconcileAction::Answer(OperatorDecision::Landed { .. }),
        ) => {
            let accepted = accepted.ok_or("missing withdrawal evidence")?;
            Ok(ShareRelease {
                open: Some(OpenWithdraw::Accepted {
                    outflow_id: accepted.outflow_id,
                    amount: accepted.amount.clone(),
                    after_index: *after_index,
                    at: now,
                }),
                rest_is_absent: false,
            })
        }
        // Rule 2: the operator saw that the withdraw did not run. The bot withdraws the amount again later.
        (Some(OpenWithdraw::Submitting { .. }), ReconcileAction::Answer(OperatorDecision::Absent)) => {
            Ok(ShareRelease {
                open: None,
                rest_is_absent: false,
            })
        }
        // Rule 3: a withdraw with an unknown outcome needs an answer, because a plain release could withdraw twice.
        (Some(OpenWithdraw::Submitting { .. }), _) => Err(format!(
            "row {row_id} has a withdraw with an unknown outcome; answer --landed <withdraw id> or --absent"
        )),
        // Rule 4: a payout is late. The bot waits for it again from now, without a new withdraw.
        (
            Some(OpenWithdraw::Accepted {
                outflow_id,
                amount,
                after_index,
                ..
            }),
            ReconcileAction::Release,
        ) => Ok(ShareRelease {
            open: Some(OpenWithdraw::Accepted {
                outflow_id: outflow_id.clone(),
                amount: amount.clone(),
                after_index: *after_index,
                at: now,
            }),
            rest_is_absent: false,
        }),
        // Rule 5: no open withdraw. The bot withdraws the amount that is still held.
        (None, ReconcileAction::Release) => Ok(ShareRelease {
            open: None,
            rest_is_absent: false,
        }),
        // Rule 6: no open withdraw, and the operator saw that the position is empty. The row goes to the swap with the amount that arrived.
        (None, ReconcileAction::Answer(OperatorDecision::Absent)) => Ok(ShareRelease {
            open: None,
            rest_is_absent: true,
        }),
        // Rule 7: an answer that does not fit the open withdraw.
        _ => Err(format!("row {row_id} has no open question for this answer; use --release")),
    }
}

fn has_parked_leg(state: &MultiVenueExecutionState) -> bool {
    state
        .legs
        .iter()
        .any(|leg| leg.status == VenueLegStatus::OperatorRequired)
}

/// Queues a released row with fresh attempt, failure, and route-search budgets.
fn requeue(row: &mut LiqResultRecord, wrapper: &mut LiqMetaWrapper) {
    row.status = ResultStatus::Enqueued;
    row.error_count = 0;
    row.attempt = 0;
    row.last_error = None;
    clear_retry_state(wrapper);
}

/// Clears the route-search deadline and the retry counters of a released row.
/// An old deadline would sweep the row on its next finalize run, with no new route search.
fn clear_retry_state(wrapper: &mut LiqMetaWrapper) {
    if let Some(holding) = wrapper.share_holding.as_mut() {
        holding.shortfall_since = None;
    }
    wrapper.no_route_since = None;
    wrapper.recovery_preparation_failures = 0;
    wrapper.last_retry_reason = None;
}

fn parked_leg_index(state: &MultiVenueExecutionState, leg_id: Option<&str>) -> Result<usize, String> {
    let parked: Vec<usize> = state
        .legs
        .iter()
        .enumerate()
        .filter(|(_, leg)| leg.status == VenueLegStatus::OperatorRequired)
        .map(|(index, _)| index)
        .collect();
    match (leg_id, parked.as_slice()) {
        (Some(id), _) => parked
            .into_iter()
            .find(|&index| state.legs[index].leg_id == id)
            .ok_or_else(|| format!("leg {id} is not parked")),
        (None, [index]) => Ok(*index),
        (None, []) => Err("no leg of this row is parked".to_string()),
        (None, _) => Err(format!("{} legs are parked; choose one with --leg", parked.len())),
    }
}

#[cfg(test)]
mod tests {
    use candid::Principal;

    use super::*;

    fn submitting() -> OpenWithdraw {
        OpenWithdraw::Submitting {
            amount: Nat::from(40_000u64),
            shares_before: Nat::from(777u64),
            expiry_timestamp: Some(61),
            after_index: 5,
            at: 1,
        }
    }

    fn accepted() -> OpenWithdraw {
        OpenWithdraw::Accepted {
            outflow_id: "withdraw_3".to_string(),
            amount: Nat::from(40_000u64),
            after_index: 5,
            at: 1,
        }
    }

    fn landed() -> ReconcileAction {
        ReconcileAction::Answer(OperatorDecision::Landed {
            receipt: "withdraw_9".to_string(),
        })
    }

    /// One row for each pair of open withdraw and operator action. `None` means that the action is refused.
    /// Each kind of mismatch names its own place to look, and a successful receipt has no refusal.
    #[test]
    fn a_payout_mismatch_refusal_names_where_the_collateral_may_be() {
        let requested = Principal::management_canister();
        let credited = Principal::anonymous();
        let receiver = Principal::from_slice(&[21]);
        let refusal = |mismatch| {
            payout_mismatch_refusal("7", &ExecutionStatus::CollateralPayoutMismatch(mismatch), receiver)
                .expect("a refusal")
        };

        let missing = refusal(CollateralPayoutError::MissingShareProfile);
        assert!(missing.contains("row 7 cannot be released"), "{missing}");
        assert!(missing.contains(&receiver.to_text()), "{missing}");

        let wrong = refusal(CollateralPayoutError::WrongProfile { requested, credited });
        assert!(
            wrong.contains(&format!("profile {credited}, not to the requested profile {requested}")),
            "{wrong}"
        );
        assert!(wrong.contains(&receiver.to_text()), "{wrong}");

        let not_requested = refusal(CollateralPayoutError::SharesNotRequested);
        assert!(not_requested.contains("did not ask for shares"), "{not_requested}");

        assert_eq!(payout_mismatch_refusal("7", &ExecutionStatus::Success, receiver), None);
    }

    #[test]
    fn share_release_follows_its_rules_in_order() {
        let proof = crate::liquidation::share_position_adapter::WithdrawAccepted {
            accepted_at: None,
            outflow_id: "withdraw_9".into(),
            amount: 35_000u64.into(),
        };
        let capped = share_release("7", Some(&submitting()), &landed(), Some(proof), 100).unwrap();
        assert!(matches!(capped.open, Some(OpenWithdraw::Accepted { amount, .. }) if amount == 35_000u64));
        let (landed, absent, release) = (
            landed(),
            ReconcileAction::Answer(OperatorDecision::Absent),
            ReconcileAction::Release,
        );
        let wait_for = |id: &str| {
            Some(ShareRelease {
                open: Some(OpenWithdraw::Accepted {
                    outflow_id: id.to_string(),
                    amount: Nat::from(40_000u64),
                    after_index: 5,
                    at: 100,
                }),
                rest_is_absent: false,
            })
        };
        let no_open = |rest_is_absent: bool| {
            Some(ShareRelease {
                open: None,
                rest_is_absent,
            })
        };
        let (withdraw_again, swap_what_arrived) = (|| no_open(false), || no_open(true));
        #[rustfmt::skip]
        let cases = [
            ("rule 1: unknown outcome, landed", Some(submitting()), &landed, None),
            ("rule 2: unknown outcome, absent", Some(submitting()), &absent, withdraw_again()),
            ("rule 3: unknown outcome, release", Some(submitting()), &release, None),
            ("rule 4: late payout, release", Some(accepted()), &release, wait_for("withdraw_3")),
            ("rule 5: nothing open, release", None, &release, withdraw_again()),
            ("rule 6: nothing open, absent", None, &absent, swap_what_arrived()),
            ("rule 7: late payout, landed", Some(accepted()), &landed, None),
            ("rule 7: late payout, absent", Some(accepted()), &absent, None),
            ("rule 7: nothing open, landed", None, &landed, None),
        ];
        for (name, open, action, expected) in cases {
            assert_eq!(
                share_release("7", open.as_ref(), action, None, 100).ok(),
                expected,
                "{name}"
            );
        }
    }
}
