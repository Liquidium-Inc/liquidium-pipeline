use super::super::*;

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

use async_trait::async_trait;
use candid::{Nat, Principal};
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::{AccountEntry, LedgerParty, LedgerTransfer, MockLedgerHistoryBackend},
    pipeline_agent::MockPipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    transfer::actions::{MockTransferActions, TransferFailure},
    types::protocol_types::{
        AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, TransferStatus,
        TxStatus,
    },
};
use num_traits::ToPrimitive;

use crate::{
    executors::executor::ExecutorRequest,
    finalizers::{
        finalizer::{Finalizer, FinalizerError, FinalizerResult, UnswappedCollateral},
        multi_venue::{ICPSWAP_VENUE_ID, MEXC_VENUE_ID, VenueLegProgress, VenueRoutePreview},
        profit_calculator::SimpleProfitCalculator,
    },
    persistance::{
        FINALIZER_META_V2_VERSION, FinalizerMetaPayload, FinalizerMetaV2, LiqMetaWrapper, LiqResultRecord,
        MultiVenueExecutionOutcome, MultiVenueExecutionState, RecoverySweepState, RecoverySweepStatus, ResultStatus,
        VenueExecutionState, VenueLegFailure, VenueLegState, VenueLegStatus, WalStore,
    },
    stage::PipelineStage,
    stages::{
        executor::{ExecutionReceipt, ExecutionStatus},
        finalize::{
            FinalizeStage, MAX_FINALIZER_ATTEMPTS, MAX_FINALIZER_ERRORS, MAX_RECOVERY_PREPARATION_FAILURES,
            RECOVERY_PREPARATION_RETRY_SECS,
        },
    },
    swappers::model::{SwapExecution, SwapQuote, SwapQuoteLeg, SwapRequest},
    utils::{CKUSDC_LEDGER_PRINCIPAL, CKUSDT_LEDGER_PRINCIPAL, ICP_LEDGER_PRINCIPAL},
    wal::{decode_receipt_wrapper, encode_meta, liq_id_from_receipt},
    watchdog::{Watchdog, WatchdogEvent},
};

const TOTAL_PAY: u64 = 100_000_000;
const DEBT_REPAID: u64 = 190_000_000;

#[derive(Default)]
struct RecordingWatchdog(Mutex<Vec<(String, String)>>);

impl RecordingWatchdog {
    /// Captured operator escalations as `(execution_id, pending_step)`.
    fn alerts(&self) -> Vec<(String, String)> {
        self.0.lock().expect("watchdog lock").clone()
    }
}

#[async_trait]
impl Watchdog for RecordingWatchdog {
    async fn notify(&self, event: WatchdogEvent<'_>) {
        if let WatchdogEvent::OperatorRequired {
            execution_id,
            pending_step,
            ..
        } = event
        {
            self.0.lock().expect("watchdog lock").push((execution_id, pending_step));
        }
    }
}

struct TestWal {
    row: Mutex<Option<LiqResultRecord>>,
}

impl TestWal {
    fn with_receipt(receipt: &ExecutionReceipt) -> Self {
        let wrapper = LiqMetaWrapper::new(receipt.clone());
        Self::with_wrapper(wrapper)
    }

    fn with_wrapper(wrapper: LiqMetaWrapper) -> Self {
        let mut row = LiqResultRecord {
            id: liq_id_from_receipt(&wrapper.receipt).expect("liquidation id"),
            status: ResultStatus::Enqueued,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: 0,
            updated_at: 0,
            meta_json: String::new(),
        };
        encode_meta(&mut row, &wrapper).expect("encode wrapper");
        Self {
            row: Mutex::new(Some(row)),
        }
    }

    /// Seeds a row whose recovery sweep was committed by an earlier process, so
    /// the finalizer under test can only reach it by loading it back.
    fn with_recovery_sweep(receipt: &ExecutionReceipt, status: RecoverySweepStatus) -> Self {
        let collateral = receipt.request.collateral_asset.clone();
        let state = RecoverySweepState {
            liquidation_id: liq_id_from_receipt(receipt).expect("liquidation id"),
            reason: "no viable swap route: MEXC amount is below its minimum".to_string(),
            amount: ChainTokenAmount::from_raw(collateral, Nat::from(TOTAL_PAY - 10_000)),
            destination: ChainAccount::IcpLedger(
                ic_ledger_types::AccountIdentifier::new(
                    &recovery_account().owner,
                    &ic_ledger_types::Subaccount(recovery_account().subaccount.expect("recovery subaccount")),
                )
                .to_hex(),
            ),
            status,
            txid: match status {
                RecoverySweepStatus::Completed => Some("earlier-recovery-block".to_string()),
                _ => None,
            },
            last_error: None,
        };
        Self::with_wrapper(LiqMetaWrapper {
            receipt: receipt.clone(),
            meta: Vec::new(),
            finalizer_decision: None,
            profit_snapshot: None,
            venue_execution: None,
            meta_v2: Some(FinalizerMetaV2 {
                version: FINALIZER_META_V2_VERSION,
                payload: FinalizerMetaPayload::RecoverySweep(state),
            }),
            share_holding: None,
            shortfall_since: None,
            no_route_since: None,
            recovery_preparation_failures: 0,
            last_retry_reason: None,
        })
    }

    fn wrapper(&self) -> LiqMetaWrapper {
        let row = self.row.lock().expect("WAL lock").clone().expect("WAL row");
        decode_receipt_wrapper(&row)
            .expect("decode wrapper")
            .expect("wrapper exists")
    }

    /// Rewrites the committed envelope in place, standing in for a row written
    /// by a different build of the binary.
    fn replace_wrapper(&self, wrapper: &LiqMetaWrapper) {
        let mut guard = self.row.lock().expect("WAL lock");
        let row = guard.as_mut().expect("WAL row");
        encode_meta(row, wrapper).expect("re-encode wrapper");
    }

    fn leg_statuses(&self) -> Vec<VenueLegStatus> {
        let wrapper = self.wrapper();
        let meta = wrapper.meta_v2.expect("committed meta_v2");
        let FinalizerMetaPayload::MultiVenueSwap(state) = meta.payload else {
            panic!("expected multi-venue state")
        };
        state.legs.into_iter().map(|leg| leg.status).collect()
    }
}

#[async_trait]
impl WalStore for TestWal {
    async fn pending_supply_share_change(&self, _pool: Principal) -> anyhow::Result<bool> {
        Ok(false)
    }

    async fn save_holding(
        &self,
        prior: &LiqResultRecord,
        next: &LiqResultRecord,
        attempt: Option<crate::persistance::HoldingAttempt>,
    ) -> anyhow::Result<()> {
        assert!(attempt.is_none());
        let mut saved = self.row.lock().expect("WAL lock");
        let row = saved.as_mut().expect("WAL row");
        anyhow::ensure!(row.id == prior.id && row.status == prior.status && row.meta_json == prior.meta_json);
        *row = next.clone();
        Ok(())
    }

    async fn upsert_result(&self, row: LiqResultRecord) -> anyhow::Result<()> {
        *self.row.lock().expect("WAL lock") = Some(row);
        Ok(())
    }

    async fn get_result(&self, liq_id: &str) -> anyhow::Result<Option<LiqResultRecord>> {
        Ok(self
            .row
            .lock()
            .expect("WAL lock")
            .clone()
            .filter(|row| row.id == liq_id))
    }

    async fn list_by_status(&self, _status: ResultStatus, _limit: usize) -> anyhow::Result<Vec<LiqResultRecord>> {
        Ok(Vec::new())
    }

    async fn get_pending(&self, _limit: usize) -> anyhow::Result<Vec<LiqResultRecord>> {
        Ok(Vec::new())
    }

    async fn update_status(&self, _liq_id: &str, _next: ResultStatus, _bump_attempt: bool) -> anyhow::Result<()> {
        Ok(())
    }

    async fn update_failure(
        &self,
        _liq_id: &str,
        _next: ResultStatus,
        _last_error: String,
        _bump_attempt: bool,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    async fn delete(&self, _liq_id: &str) -> anyhow::Result<()> {
        Ok(())
    }
}

/// Multi-row WAL used to prove that one parked or retryable venue execution
/// cannot prevent the outer finalize batch from advancing the following row.
struct BatchWal {
    rows: Mutex<Vec<LiqResultRecord>>,
    recovery_writes_to_fail: AtomicUsize,
    fail_reads: bool,
}

impl BatchWal {
    fn new(receipts: impl IntoIterator<Item = ExecutionReceipt>) -> Self {
        Self {
            rows: Mutex::new(receipts.into_iter().map(row_for_receipt).collect()),
            recovery_writes_to_fail: AtomicUsize::new(0),
            fail_reads: false,
        }
    }

    fn status(&self, liquidation_id: u128) -> ResultStatus {
        self.rows
            .lock()
            .expect("batch WAL lock")
            .iter()
            .find(|row| row.id == liquidation_id.to_string())
            .expect("batch WAL row")
            .status
    }

    fn row(&self, liquidation_id: u128) -> LiqResultRecord {
        self.rows
            .lock()
            .expect("batch WAL lock")
            .iter()
            .find(|row| row.id == liquidation_id.to_string())
            .expect("batch WAL row")
            .clone()
    }

    fn update_row(&self, liquidation_id: u128, update: impl FnOnce(&mut LiqResultRecord)) {
        let mut rows = self.rows.lock().expect("batch WAL lock");
        update(
            rows.iter_mut()
                .find(|row| row.id == liquidation_id.to_string())
                .expect("batch WAL row"),
        );
    }

    fn make_retry_due(&self, liquidation_id: u128) {
        self.rows
            .lock()
            .expect("batch WAL lock")
            .iter_mut()
            .find(|row| row.id == liquidation_id.to_string())
            .expect("batch WAL row")
            .updated_at = 0;
    }

    fn committed_state(&self, liquidation_id: u128) -> MultiVenueExecutionState {
        let rows = self.rows.lock().expect("batch WAL lock");
        let row = rows
            .iter()
            .find(|row| row.id == liquidation_id.to_string())
            .expect("batch WAL row");
        let wrapper = decode_receipt_wrapper(row)
            .expect("decode batch WAL row")
            .expect("batch WAL wrapper");
        let FinalizerMetaPayload::MultiVenueSwap(state) = wrapper.meta_v2.expect("committed meta_v2").payload else {
            panic!("expected multi-venue state")
        };
        state
    }
}

#[async_trait]
impl WalStore for BatchWal {
    async fn pending_supply_share_change(&self, _pool: Principal) -> anyhow::Result<bool> {
        Ok(false)
    }

    async fn upsert_result(&self, row: LiqResultRecord) -> anyhow::Result<()> {
        let is_recovery_commit = decode_receipt_wrapper(&row)
            .expect("test wrapper")
            .and_then(|wrapper| wrapper.meta_v2)
            .is_some_and(|meta| {
                matches!(
                    meta.payload,
                    FinalizerMetaPayload::RecoverySweep(RecoverySweepState {
                        status: RecoverySweepStatus::ReadyToSubmit | RecoverySweepStatus::OperatorRequired,
                        ..
                    })
                )
            });
        if is_recovery_commit
            && self
                .recovery_writes_to_fail
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
                .is_ok()
        {
            return Err(anyhow::anyhow!("injected recovery WAL write failure"));
        }
        let mut rows = self.rows.lock().expect("batch WAL lock");
        if let Some(existing) = rows.iter_mut().find(|existing| existing.id == row.id) {
            *existing = row;
        } else {
            rows.push(row);
        }
        Ok(())
    }

    async fn get_result(&self, liq_id: &str) -> anyhow::Result<Option<LiqResultRecord>> {
        anyhow::ensure!(!self.fail_reads, "injected journal read failure");
        Ok(self
            .rows
            .lock()
            .expect("batch WAL lock")
            .iter()
            .find(|row| row.id == liq_id)
            .cloned())
    }

    async fn list_by_status(&self, status: ResultStatus, limit: usize) -> anyhow::Result<Vec<LiqResultRecord>> {
        Ok(self
            .rows
            .lock()
            .expect("batch WAL lock")
            .iter()
            .filter(|row| row.status == status)
            .take(limit)
            .cloned()
            .collect())
    }

    async fn get_pending(&self, limit: usize) -> anyhow::Result<Vec<LiqResultRecord>> {
        Ok(self
            .rows
            .lock()
            .expect("batch WAL lock")
            .iter()
            .filter(|row| {
                matches!(
                    row.status,
                    ResultStatus::Enqueued | ResultStatus::InFlight | ResultStatus::FailedRetryable
                )
            })
            .take(limit)
            .cloned()
            .collect())
    }

    async fn update_status(&self, liq_id: &str, next: ResultStatus, bump_attempt: bool) -> anyhow::Result<()> {
        let mut rows = self.rows.lock().expect("batch WAL lock");
        let row = rows.iter_mut().find(|row| row.id == liq_id).expect("batch WAL row");
        row.status = next;
        if bump_attempt {
            row.attempt += 1;
        }
        // As the store: an error-free release restarts the strikes.
        if matches!(next, ResultStatus::Enqueued | ResultStatus::Succeeded) {
            row.error_count = 0;
            row.last_error = None;
        }
        Ok(())
    }

    async fn update_failure(
        &self,
        liq_id: &str,
        next: ResultStatus,
        last_error: String,
        bump_attempt: bool,
    ) -> anyhow::Result<()> {
        let mut rows = self.rows.lock().expect("batch WAL lock");
        let row = rows.iter_mut().find(|row| row.id == liq_id).expect("batch WAL row");
        row.status = next;
        row.last_error = Some(last_error);
        row.error_count += 1;
        if bump_attempt {
            row.attempt += 1;
        }
        Ok(())
    }

    async fn delete(&self, liq_id: &str) -> anyhow::Result<()> {
        self.rows.lock().expect("batch WAL lock").retain(|row| row.id != liq_id);
        Ok(())
    }
}

struct ScriptedAdapter {
    venue_id: &'static str,
    safe_through: Option<u64>,
    progresses: Mutex<VecDeque<VenueLegStatus>>,
    retryable_errors: Mutex<VecDeque<Option<String>>>,
    recovery_progresses: Mutex<VecDeque<VenueLegStatus>>,
    preview_calls: AtomicUsize,
    advance_calls: AtomicUsize,
    recover_calls: AtomicUsize,
    wal: Mutex<Weak<TestWal>>,
    observed_statuses: Mutex<Vec<Vec<VenueLegStatus>>>,
    /// Makes `advance` fail structurally, the way a decode or dispatch error
    /// does: the leg is never touched, so it cannot be holding funds.
    advance_failure: Option<String>,
    /// Makes `preview` fail the way a venue outage does, so the planner sees
    /// the venue as unavailable rather than as quoted.
    preview_failure: Option<String>,
    /// The open question a parked leg asks an operator.
    operator_question: Option<String>,
    /// Makes `advance` checkpoint progress tagged for another venue, which
    /// the parent refuses permanently, and return only the refusal text.
    checkpoint_foreign_venue: bool,
    /// Why a scripted `FailedPermanent` leg failed.
    failure: Option<VenueLegFailure>,
}

impl ScriptedAdapter {
    fn new(venue_id: &'static str, safe_through: Option<u64>, progresses: Vec<VenueLegStatus>) -> Self {
        Self {
            venue_id,
            safe_through,
            progresses: Mutex::new(progresses.into()),
            retryable_errors: Mutex::new(VecDeque::new()),
            recovery_progresses: Mutex::new(VecDeque::new()),
            preview_calls: AtomicUsize::new(0),
            advance_calls: AtomicUsize::new(0),
            recover_calls: AtomicUsize::new(0),
            wal: Mutex::new(Weak::new()),
            observed_statuses: Mutex::new(Vec::new()),
            advance_failure: None,
            preview_failure: None,
            operator_question: None,
            checkpoint_foreign_venue: false,
            failure: None,
        }
    }

    fn with_failure(mut self, failure: VenueLegFailure) -> Self {
        self.failure = Some(failure);
        self
    }

    fn with_foreign_checkpoint(mut self) -> Self {
        self.checkpoint_foreign_venue = true;
        self
    }

    fn with_operator_question(mut self, question: &str) -> Self {
        self.operator_question = Some(question.to_string());
        self
    }

    fn with_advance_failure(mut self, error: &str) -> Self {
        self.advance_failure = Some(error.to_string());
        self
    }

    fn with_preview_failure(mut self, error: &str) -> Self {
        self.preview_failure = Some(error.to_string());
        self
    }

    fn observe(&self, wal: &Arc<TestWal>) {
        *self.wal.lock().expect("observer lock") = Arc::downgrade(wal);
    }

    fn with_retryable_errors(self, errors: Vec<Option<String>>) -> Self {
        *self.retryable_errors.lock().expect("retry errors lock") = errors.into();
        self
    }

    fn with_recovery_progresses(self, progresses: Vec<VenueLegStatus>) -> Self {
        *self.recovery_progresses.lock().expect("recovery progress lock") = progresses.into();
        self
    }

    fn calls(&self) -> usize {
        self.advance_calls.load(Ordering::SeqCst)
    }

    fn recovery_calls(&self) -> usize {
        self.recover_calls.load(Ordering::SeqCst)
    }

    fn previews(&self) -> usize {
        self.preview_calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl MultiVenueAdapter for ScriptedAdapter {
    fn venue_id(&self) -> &'static str {
        self.venue_id
    }

    async fn preview(
        &self,
        _context: &VenuePlanningContext,
        request: &SwapRequest,
    ) -> Result<VenueRoutePreview, VenueAmountError> {
        self.preview_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = &self.preview_failure {
            return Err(error.clone().into());
        }
        let pay = request
            .pay_amount
            .value
            .0
            .to_u64()
            .ok_or_else(|| "test pay amount does not fit u64".to_string())?;
        let impact = match self.safe_through {
            Some(limit) if pay > limit => 200.0,
            _ => 50.0,
        };
        let receive = Nat::from(pay * 2);
        Ok(VenueRoutePreview::new(
            self.venue_id.to_string(),
            request.clone(),
            SwapQuote {
                pay_asset: request.pay_asset.clone(),
                pay_amount: request.pay_amount.value.clone(),
                receive_asset: request.receive_asset.clone(),
                receive_amount: receive.clone(),
                mid_price: 2.0,
                exec_price: 2.0,
                estimated_price_impact_bps: impact,
                legs: Vec::new(),
            },
            ChainTokenAmount::from_raw(debt_token(), receive),
            VenueExecutionState {
                venue: self.venue_id.to_string(),
                state: serde_json::json!({ "step": "planned" }),
            },
        ))
    }

    async fn advance(
        &self,
        leg: &VenueLegState,
        checkpoint: &dyn VenueLegCheckpoint,
    ) -> Result<VenueLegProgress, String> {
        self.advance_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = &self.advance_failure {
            return Err(error.clone());
        }
        if self.checkpoint_foreign_venue {
            checkpoint
                .checkpoint(VenueLegProgress {
                    execution: VenueExecutionState {
                        venue: "elsewhere".to_string(),
                        state: serde_json::json!({}),
                    },
                    status: VenueLegStatus::Running,
                    result: None,
                    last_error: None,
                    retryable_error: None,
                    failure: None,
                })
                .await?;
        }
        if let Some(wal) = self.wal.lock().expect("observer lock").upgrade() {
            self.observed_statuses
                .lock()
                .expect("statuses lock")
                .push(wal.leg_statuses());
        }
        let status = self
            .progresses
            .lock()
            .expect("progress lock")
            .pop_front()
            .unwrap_or(VenueLegStatus::Running);
        let result = (status == VenueLegStatus::Completed).then(|| execution_for(leg));
        let retryable_error = self
            .retryable_errors
            .lock()
            .expect("retry errors lock")
            .pop_front()
            .flatten();
        Ok(VenueLegProgress {
            execution: VenueExecutionState {
                venue: self.venue_id.to_string(),
                state: serde_json::json!({ "status": format!("{status:?}") }),
            },
            status,
            result,
            last_error: retryable_error.clone(),
            retryable_error,
            failure: self.failure.filter(|_| status == VenueLegStatus::FailedPermanent),
        })
    }

    fn operator_questions(
        &self,
        _leg: &VenueLegState,
    ) -> Result<Vec<crate::finalizers::multi_venue::OperatorQuestion>, String> {
        Ok(self
            .operator_question
            .iter()
            .map(|detail| crate::finalizers::multi_venue::OperatorQuestion { detail: detail.clone() })
            .collect())
    }

    fn operator_release(
        &self,
        _leg: &VenueLegState,
        answer: Option<&crate::outbound::driver::OperatorDecision>,
    ) -> Result<VenueExecutionState, String> {
        match (&self.operator_question, answer) {
            (Some(question), None) => Err(format!("leg waits for an answer: {question}")),
            (None, Some(_)) => Err("leg has no open question".to_string()),
            _ => Ok(VenueExecutionState {
                venue: self.venue_id.to_string(),
                state: serde_json::json!({ "released_with": format!("{answer:?}") }),
            }),
        }
    }

    async fn recover(
        &self,
        leg: &VenueLegState,
        _checkpoint: &dyn VenueLegCheckpoint,
    ) -> Result<VenueLegProgress, String> {
        self.recover_calls.fetch_add(1, Ordering::SeqCst);
        let status = self
            .recovery_progresses
            .lock()
            .expect("recovery progress lock")
            .pop_front()
            .unwrap_or(VenueLegStatus::OperatorRequired);
        Ok(VenueLegProgress {
            execution: leg.execution.clone(),
            status,
            result: (status == VenueLegStatus::Completed).then(|| execution_for(leg)),
            last_error: leg.last_error.clone(),
            retryable_error: None,
            failure: None,
        })
    }
}

fn native_icp() -> ChainToken {
    ChainToken::Icp {
        ledger: Principal::from_text(ICP_LEDGER_PRINCIPAL).expect("native ICP ledger"),
        symbol: "ICP".to_string(),
        decimals: 8,
        fee: Nat::from(10_000u64),
    }
}

fn debt_token() -> ChainToken {
    ChainToken::Icp {
        ledger: Principal::from_text(CKUSDC_LEDGER_PRINCIPAL).expect("ckUSDC ledger"),
        symbol: "ckUSDC".to_string(),
        decimals: 6,
        fee: Nat::from(10u64),
    }
}

fn ckusdt() -> ChainToken {
    ChainToken::Icp {
        ledger: Principal::from_text(CKUSDT_LEDGER_PRINCIPAL).expect("ckUSDT ledger"),
        symbol: "ckUSDT".to_string(),
        decimals: 6,
        fee: Nat::from(10_000u64),
    }
}

fn receipt() -> ExecutionReceipt {
    receipt_with_id(7)
}

fn receipt_with_id(liquidation_id: u128) -> ExecutionReceipt {
    let collateral = native_icp();
    let debt = debt_token();
    ExecutionReceipt {
        request: ExecutorRequest {
            funding: Default::default(),
            liquidation: LiquidationRequest {
                borrower: Principal::anonymous(),
                debt_pool_id: Principal::anonymous(),
                collateral_pool_id: Principal::anonymous(),
                debt_amount: Nat::from(DEBT_REPAID),
                receiver_address: Principal::anonymous(),
                buy_bad_debt: false,
                collateral_share_receiver: None,
            },
            swap_args: Some(SwapRequest {
                pay_asset: collateral.asset_id(),
                pay_amount: ChainTokenAmount::from_raw(collateral.clone(), Nat::from(1u8)),
                receive_asset: debt.asset_id(),
                receive_address: Some("receiver".to_string()),
                max_slippage_bps: Some(500),
                venue_hint: None,
            }),
            debt_asset: debt,
            collateral_asset: collateral,
            expected_profit: 0,
            ref_price: Nat::from(10_000_000_000_000_000_000_000_000_000u128),
            debt_ref_price: Nat::from(0u8),
            ref_price_at: 0,
            debt_approval_needed: false,
            min_collateral_amount: Nat::from(0u8),
        },
        liquidation_result: Some(LiquidationResult {
            supply_funding: None,
            id: liquidation_id,
            timestamp: 0,
            amounts: LiquidationAmounts {
                collateral_received: Nat::from(TOTAL_PAY),
                debt_repaid: Nat::from(DEBT_REPAID),
                collateral_received_as_shares_native: None,
            },
            collateral_asset: AssetType::Unknown,
            debt_asset: AssetType::Unknown,
            status: LiquidationStatus::Success,
            change_tx: TxStatus {
                tx_id: None,
                status: TransferStatus::Success,
            },
            collateral_tx: TxStatus {
                tx_id: None,
                status: TransferStatus::Success,
            },
            collateral_share_receiver: None,
        }),
        status: ExecutionStatus::Success,
        change_received: true,
    }
}

fn row_for_receipt(receipt: ExecutionReceipt) -> LiqResultRecord {
    let mut row = LiqResultRecord {
        id: liq_id_from_receipt(&receipt).expect("liquidation id"),
        status: ResultStatus::Enqueued,
        attempt: 0,
        error_count: 0,
        last_error: None,
        created_at: 0,
        updated_at: 0,
        meta_json: String::new(),
    };
    encode_meta(&mut row, &LiqMetaWrapper::new(receipt)).expect("encode batch WAL row");
    row
}

fn execution_for(leg: &VenueLegState) -> SwapExecution {
    SwapExecution {
        swap_id: 1,
        request_id: 1,
        status: "completed".to_string(),
        pay_asset: leg.request.pay_asset.clone(),
        pay_amount: leg.request.pay_amount.value.clone(),
        receive_asset: leg.request.receive_asset.clone(),
        receive_amount: leg.quote.estimated_receive.value.clone(),
        mid_price: 2.0,
        exec_price: 2.0,
        realized_slippage_bps: 0.0,
        legs: vec![SwapQuoteLeg {
            venue: leg.venue_id.clone(),
            route_id: leg.quote.route_id.clone(),
            pay_chain: leg.request.pay_amount.token.chain(),
            pay_symbol: leg.request.pay_amount.token.symbol(),
            pay_amount: leg.request.pay_amount.value.clone(),
            receive_chain: leg.quote.estimated_receive.token.chain(),
            receive_symbol: leg.quote.estimated_receive.token.symbol(),
            receive_amount: leg.quote.estimated_receive.value.clone(),
            price: 2.0,
            lp_fee: Nat::from(0u8),
            gas_fee: Nat::from(0u8),
        }],
        approval_count: None,
        ts: 0,
        side_costs: Vec::new(),
        side_cost_receive: None,
    }
}

fn planner_config() -> IcpswapFirstPlannerConfig {
    IcpswapFirstPlannerConfig {
        max_price_impact_bps: 100.0,
        max_route_cost_bps: 200.0,
        max_search_iterations: 16,
        dust_fallback_max_price_impact_bps: 150.0,
        max_cex_price_impact_bps: 200.0,
        cex_min_exec_usd: 0.01,
        min_net_edge_bps: 150,
        settlement_min_net_edge_bps: None,
        buy_bad_debt: false,
        bad_debt_min_net_edge_bps: 150,
        max_oracle_discount_bps: 250,
        oracle_snapshot_max_age_secs: 300,
        icpswap_test_allocation_usd: None,
        mexc_test_allocation_usd: None,
        rift_max_order_usd: 25_000.0,
        cycles_usd_per_trillion: 1.35,
    }
}

fn finalizer(adapters: Vec<Arc<dyn MultiVenueAdapter>>) -> MultiVenueFinalizer {
    MultiVenueFinalizer::new(adapters, planner_config()).expect("valid finalizer")
}

fn below_mexc_minimum_config() -> IcpswapFirstPlannerConfig {
    IcpswapFirstPlannerConfig {
        cex_min_exec_usd: 11.0,
        ..planner_config()
    }
}

fn recovery_account() -> icrc_ledger_types::icrc1::account::Account {
    icrc_ledger_types::icrc1::account::Account {
        owner: Principal::from_slice(&[42]),
        subaccount: Some([7; 32]),
    }
}

fn committed_recovery_state(wal: &TestWal) -> crate::persistance::RecoverySweepState {
    let meta = wal.wrapper().meta_v2.expect("committed meta_v2");
    let FinalizerMetaPayload::RecoverySweep(state) = meta.payload else {
        panic!("expected recovery sweep state")
    };
    state
}

fn recovery_retry_wal(expired: bool) -> Arc<BatchWal> {
    let wal = Arc::new(BatchWal::new([receipt()]));
    wal.update_row(7, |row| {
        let mut wrapper = decode_receipt_wrapper(row).unwrap().unwrap();
        if expired {
            wrapper.no_route_since = Some(crate::utils::now_ts() - crate::persistance::NO_ROUTE_RETRY_WINDOW_SECS);
        }
        row.error_count = MAX_FINALIZER_ERRORS + 3;
        row.last_error = Some("earlier route searches failed".to_string());
        encode_meta(row, &wrapper).unwrap();
    });
    wal
}

fn recovery_retry_stage(
    wal: Arc<BatchWal>,
    adapter: Arc<ScriptedAdapter>,
    transfers: Arc<MockTransferActions>,
    watchdog: Arc<RecordingWatchdog>,
) -> FinalizeStage<MultiVenueFinalizer, BatchWal, SimpleProfitCalculator, MockPipelineAgent> {
    let finalizer = MultiVenueFinalizer::new(vec![adapter], below_mexc_minimum_config())
        .unwrap()
        .with_watchdog(watchdog.clone())
        .with_recovery_sweep(transfers, recovery_account());
    FinalizeStage::new(
        wal,
        Arc::new(finalizer),
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        5,
        120,
    )
    .with_watchdog(watchdog)
}

#[tokio::test]
async fn unexpected_tokens_for_an_old_trader_remain_releasable_for_verification() {
    use crate::operator::{ReconcileAction, ReconcileRequest};
    use crate::persistance::{FinalizerRetryReason, sqlite::SqliteWalStore};
    let file = tempfile::NamedTempFile::new().unwrap();
    let wal = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
    let mut previous = receipt();
    previous.request.liquidation.collateral_share_receiver = Some(Principal::from_slice(&[8]));
    let mut result = previous.liquidation_result.take().unwrap();
    result.collateral_asset = AssetType::CkAsset(Principal::from_text(ICP_LEDGER_PRINCIPAL).unwrap());
    result.collateral_tx.tx_id = Some("123".into());
    let mut row = row_for_receipt(ExecutionReceipt::from_result(previous.request, result));
    let mut wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
    wrapper.recovery_preparation_failures = MAX_RECOVERY_PREPARATION_FAILURES - 1;
    encode_meta(&mut row, &wrapper).unwrap();
    wal.upsert_result(row).await.unwrap();
    let trader = recovery_account().owner;
    let venue = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = Arc::new(
        finalizer(vec![venue.clone()]).with_recovery_sweep(Arc::new(MockTransferActions::new()), recovery_account()),
    );
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Nat>()
        .once()
        .return_once(|_, _, _| Ok(TOTAL_PAY.into()));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer.clone(),
        Arc::new(SimpleProfitCalculator),
        Arc::new(agent),
        Principal::anonymous(),
        0,
        0,
    )
    .with_trader(trader);
    assert!(stage.process(&()).await.unwrap().is_empty());
    let parked = wal.get_result("7").await.unwrap().unwrap();
    assert_eq!(parked.status, ResultStatus::OperatorRequired);
    let saved = decode_receipt_wrapper(&parked).unwrap().unwrap();
    assert_eq!(saved.last_retry_reason, Some(FinalizerRetryReason::RecoveryPreparation));
    assert!(saved.meta_v2.is_none());
    assert_eq!(venue.calls(), 0);
    finalizer
        .reconcile(
            wal.as_ref(),
            &ReconcileRequest {
                liq_id: "7".into(),
                leg_id: None,
                action: ReconcileAction::Release,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        wal.get_result("7").await.unwrap().unwrap().status,
        ResultStatus::Enqueued
    );
}

#[tokio::test]
async fn unexpected_tokens_require_the_exact_trader_credit_before_recovery() {
    let trader = recovery_account().owner;
    let pool = Principal::from_slice(&[9]);
    let ledger = Principal::from_text(ICP_LEDGER_PRINCIPAL).unwrap();
    let mut request = receipt().request;
    let profile = Principal::from_slice(&[8]);
    request.funding = crate::liquidation::funding_policy::SelectedFunding::Supply { profile };
    request.liquidation.collateral_share_receiver = Some(profile);
    request.liquidation.collateral_pool_id = pool;
    request.liquidation.receiver_address = trader;
    let mut result = receipt().liquidation_result.unwrap();
    result.collateral_asset = AssetType::CkAsset(ledger);
    result.collateral_tx.tx_id = Some("123".into());
    let receipt = ExecutionReceipt::from_result(request, result);
    for (from, to, amount, index, matches) in [
        (pool, trader, TOTAL_PAY, 123, true),
        (pool, trader, TOTAL_PAY - 1, 123, false),
        (pool, trader, TOTAL_PAY, 122, false),
        (pool, profile, TOTAL_PAY, 123, false),
        (profile, trader, TOTAL_PAY, 123, false),
    ] {
        let wal = Arc::new(BatchWal::new([receipt.clone()]));
        let mut history = MockLedgerHistoryBackend::new();
        history
            .expect_replicated_page()
            .once()
            .return_once(move |asset, account, before, limit| {
                assert_eq!((asset, account, before, limit), (ledger, trader.into(), Some(124), 1));
                let transfer = LedgerTransfer {
                    index,
                    from: LedgerParty::Account(from.into()),
                    to: LedgerParty::Account(to.into()),
                    amount: amount.into(),
                    memo: None,
                    timestamp_nanos: None,
                };
                Ok(vec![AccountEntry {
                    index,
                    transfer: Some((transfer, None)),
                    created_at: None,
                    timestamp_nanos: None,
                    other: None,
                }])
            });
        let mut transfers = MockTransferActions::new();
        if matches {
            transfers.expect_transfer().once().return_once(|_, _, amount| {
                assert_eq!(amount, Nat::from(TOTAL_PAY - 10_000));
                Ok("recovery-block".into())
            });
        }
        let venue = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
        let finalizer = finalizer(vec![venue.clone()])
            .with_payout_history(Arc::new(history))
            .with_recovery_sweep(Arc::new(transfers), recovery_account());
        let stage = FinalizeStage::new(
            wal.clone(),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
            5,
            120,
        );
        let outcomes = stage.process(&()).await.unwrap();
        if matches {
            assert_eq!(outcomes.len(), 1);
            assert_eq!(wal.status(7), ResultStatus::Succeeded);
            assert!(stage.process(&()).await.unwrap().is_empty());
        } else {
            assert!(outcomes.is_empty());
            assert_eq!(wal.status(7), ResultStatus::FailedRetryable);
            assert!(decode_receipt_wrapper(&wal.row(7)).unwrap().unwrap().meta_v2.is_none());
        }
        assert_eq!(venue.previews(), 0);
        assert_eq!(venue.calls(), 0);
    }
}

#[tokio::test]
async fn below_minimum_route_sweeps_exact_collateral_minus_fee_to_recovery() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let destination = recovery_account();
    let expected_account_id = ic_ledger_types::AccountIdentifier::new(
        &destination.owner,
        &ic_ledger_types::Subaccount(destination.subaccount.unwrap()),
    )
    .to_hex();
    let mut transfers = MockTransferActions::new();
    transfers
        .expect_transfer()
        .withf(move |token, account, amount| {
            token.symbol() == "ICP"
                && account == &ChainAccount::IcpLedger(expected_account_id.clone())
                && amount == &Nat::from(TOTAL_PAY - 10_000)
        })
        .times(1)
        .returning(|_, _, _| Ok("recovery-block-123".to_string()));
    let finalizer = MultiVenueFinalizer::new(vec![mexc.clone()], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), destination);

    let completed = finalizer.finalize(&wal, receipt).await.expect("sweep to recovery");

    assert!(completed.finalized);
    assert!(!completed.operator_required);
    assert_eq!(completed.swapper.as_deref(), Some("recovery"));
    assert_eq!(completed.unswapped, Some(UnswappedCollateral::Recovered));
    // No venue is touched: the sweep exists because none could execute.
    assert_eq!(mexc.calls(), 0);
    let state = committed_recovery_state(&wal);
    assert_eq!(state.status, RecoverySweepStatus::Completed);
    assert_eq!(state.amount.value, Nat::from(TOTAL_PAY - 10_000));
    assert_eq!(state.txid.as_deref(), Some("recovery-block-123"));
}

/// The transfer must be durable before it is submitted, so that a reader who
/// finds it can tell a planned sweep apart from an unrecorded one.
#[tokio::test]
async fn recovery_transfer_is_persisted_as_ready_before_it_is_submitted() {
    let receipt = receipt();
    let wal = Arc::new(TestWal::with_receipt(&receipt));
    let observed = Arc::new(Mutex::new(None));
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));

    let mut transfers = MockTransferActions::new();
    let seen = observed.clone();
    let wal_during_transfer = wal.clone();
    transfers.expect_transfer().times(1).returning(move |_, _, _| {
        *seen.lock().expect("observation lock") = Some(committed_recovery_state(&wal_during_transfer));
        Ok("recovery-block-123".to_string())
    });

    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), recovery_account());
    finalizer
        .finalize(wal.as_ref(), receipt)
        .await
        .expect("sweep to recovery");

    let during = observed
        .lock()
        .expect("observation lock")
        .clone()
        .expect("transfer ran");
    assert_eq!(during.status, RecoverySweepStatus::ReadyToSubmit);
    assert_eq!(during.amount.value, Nat::from(TOTAL_PAY - 10_000));
    assert!(during.txid.is_none());
}

mod cketh_bridge_minimum {
    use super::*;
    use crate::{bridge::runtime::BridgeRuntime, finalizers::cex::finalizer::CexVenueFinalizer};
    use liquidium_pipeline_connectors::backend::{
        bridge_backend::{BridgeFeeBudget, MockBridgeBackend},
        cex_backend::MockCexBackend,
    };
    use liquidium_pipeline_core::tokens::token_registry::TokenRegistry;

    const COLLATERAL: u64 = 4_000_000_000_000_000;
    const LEDGER_FEE: u64 = 2_000_000_000_000;

    fn setup(debt: ChainToken, bridge_unavailable: bool) -> (ExecutionReceipt, Arc<CexVenueFinalizer<MockCexBackend>>) {
        let collateral = ChainToken::Icp {
            ledger: Principal::from_text("ss2fx-dyaaa-aaaar-qacoq-cai").unwrap(),
            symbol: "ckETH".into(),
            decimals: 18,
            fee: Nat::from(LEDGER_FEE),
        };
        let mut receipt = receipt();
        receipt.request.collateral_asset = collateral.clone();
        receipt.request.debt_asset = debt.clone();
        receipt.request.ref_price = Nat::from(2_500_000_000_000_000_000_000_000_000_000u128);
        let swap = receipt.request.swap_args.as_mut().unwrap();
        swap.pay_asset = collateral.asset_id();
        swap.pay_amount = ChainTokenAmount::from_raw(collateral.clone(), Nat::from(COLLATERAL));
        swap.receive_asset = debt.asset_id();
        receipt.liquidation_result.as_mut().unwrap().amounts.collateral_received = Nat::from(COLLATERAL);

        let mut bridge = MockBridgeBackend::new();
        bridge.expect_get_fee_budget().times(1).returning(move |_, _, _| {
            if bridge_unavailable {
                Err("minter unavailable".into())
            } else {
                Ok(BridgeFeeBudget {
                    source_fee_budget: 0.00005,
                    ..BridgeFeeBudget::default()
                })
            }
        });
        bridge
            .expect_get_minimum_bridge_amount()
            .times(usize::from(!bridge_unavailable))
            .returning(|_, _, _| Ok(0.005));
        bridge.expect_submit_bridge().times(0);
        let mut venue_transfers = MockTransferActions::new();
        venue_transfers.expect_transfer().times(0);
        // No exchange calls are allowed: the bridge minimum rejects the route before its quote.
        let mexc = CexVenueFinalizer::new(
            Arc::new(MockCexBackend::new()),
            Arc::new(venue_transfers),
            Principal::anonymous(),
            200.0,
            0.01,
            0.7,
        )
        .with_token_registry(Arc::new(TokenRegistry::new(std::collections::HashMap::from([
            (collateral.asset_id(), collateral),
            (debt.asset_id(), debt),
        ]))))
        .with_bridge_runtime(BridgeRuntime::for_tests(Arc::new(bridge)));
        (receipt, Arc::new(mexc))
    }

    #[tokio::test]
    async fn bridge_minimum_sweeps_cketh_to_recovery_and_persists_the_reason() {
        for debt in [debt_token(), ckusdt()] {
            let (receipt, mexc) = setup(debt, false);
            let wal = TestWal::with_receipt(&receipt);
            let destination = recovery_account();
            let mut transfers = MockTransferActions::new();
            transfers
                .expect_transfer()
                .times(1)
                .withf(move |token, account, amount| {
                    token.symbol() == "ckETH"
                        && account == &ChainAccount::Icp(destination)
                        && amount == &Nat::from(COLLATERAL - LEDGER_FEE)
                })
                .returning(|_, _, _| Ok("cketh-recovery-block".into()));
            let finalizer = MultiVenueFinalizer::new(vec![mexc], planner_config())
                .unwrap()
                .with_recovery_sweep(Arc::new(transfers), destination);

            let result = finalizer
                .finalize(&wal, receipt.clone())
                .await
                .expect("recover unbridgeable ckETH");

            assert!(result.finalized);
            assert_eq!(result.swapper.as_deref(), Some("recovery"));
            let state = committed_recovery_state(&wal);
            assert_eq!(state.amount.value, Nat::from(COLLATERAL - LEDGER_FEE));
            assert_eq!(state.txid.as_deref(), Some("cketh-recovery-block"));
            assert!(state.reason.contains("ckETH -> ETH"));
            assert!(state.reason.contains("0.005"));
            assert!(state.reason.contains("after fee reserves"));
            // Repeated finalization reads the completed sweep and never transfers again.
            assert!(finalizer.finalize(&wal, receipt).await.unwrap().finalized);
        }
    }

    #[tokio::test]
    async fn executable_sibling_venue_is_used_instead_of_recovery() {
        let (receipt, mexc) = setup(debt_token(), false);
        let wal = TestWal::with_receipt(&receipt);
        let other = Arc::new(ScriptedAdapter::new("other", None, vec![VenueLegStatus::Completed]));
        let mut transfers = MockTransferActions::new();
        transfers.expect_transfer().times(0);
        let finalizer = MultiVenueFinalizer::new(vec![mexc, other.clone()], planner_config())
            .unwrap()
            .with_recovery_sweep(Arc::new(transfers), recovery_account());

        assert!(finalizer.finalize(&wal, receipt).await.unwrap().finalized);

        assert_eq!(other.calls(), 1);
        let FinalizerMetaPayload::MultiVenueSwap(state) = wal.wrapper().meta_v2.unwrap().payload else {
            panic!("the executable route should be committed instead of recovery");
        };
        assert_eq!(state.legs.len(), 1);
        assert_eq!(state.legs[0].venue_id, "other");
    }

    #[tokio::test]
    async fn unavailable_bridge_or_sibling_venue_never_triggers_recovery() {
        for bridge_unavailable in [true, false] {
            let (receipt, mexc) = setup(debt_token(), bridge_unavailable);
            let wal = TestWal::with_receipt(&receipt);
            let mut transfers = MockTransferActions::new();
            transfers.expect_transfer().times(0);
            let mut venues: Vec<Arc<dyn MultiVenueAdapter>> = vec![mexc];
            if !bridge_unavailable {
                venues.push(Arc::new(
                    ScriptedAdapter::new("other", None, vec![]).with_preview_failure("venue unavailable"),
                ));
            }
            let finalizer = MultiVenueFinalizer::new(venues, planner_config())
                .unwrap()
                .with_recovery_sweep(Arc::new(transfers), recovery_account());

            let error = finalizer
                .finalize(&wal, receipt)
                .await
                .expect_err("outages remain retryable");

            assert!(error.to_string().contains("unavailable"));
            assert!(
                matches!(error, FinalizerError::NoRoute(_)),
                "an outage is a route that may return"
            );
            assert!(wal.wrapper().meta_v2.is_none());
        }
    }
}

#[tokio::test]
async fn sqlite_route_write_failures_retry_and_alert_without_submitting() {
    use diesel::{Connection, SqliteConnection, connection::SimpleConnection};
    for recovery in [false, true] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        let wal = Arc::new(crate::persistance::sqlite::SqliteWalStore::new(path).unwrap());
        let mut initial = row_for_receipt(receipt());
        initial.error_count = MAX_FINALIZER_ERRORS;
        initial.status = ResultStatus::FailedRetryable;
        let mut wrapper = decode_receipt_wrapper(&initial).unwrap().unwrap();
        wrapper.no_route_since = Some(crate::utils::now_ts() - 10);
        wrapper.last_retry_reason = Some(crate::persistance::FinalizerRetryReason::NoRoute);
        encode_meta(&mut initial, &wrapper).unwrap();
        wal.upsert_result(initial).await.unwrap();
        let mut conn = SqliteConnection::establish(path).unwrap();
        conn.batch_execute(
            "CREATE TRIGGER reject_all BEFORE UPDATE ON liquidation_results
                 BEGIN SELECT RAISE(ABORT, 'journal unavailable'); END;
                 CREATE TRIGGER reject_plan BEFORE UPDATE ON liquidation_results
                 WHEN json_extract(NEW.meta_json, '$.meta_v2') IS NOT NULL
                 BEGIN SELECT RAISE(ABORT, 'route write unavailable'); END;",
        )
        .unwrap();
        let adapter = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
        let (config, limit, alert) = if recovery {
            (
                below_mexc_minimum_config(),
                MAX_RECOVERY_PREPARATION_FAILURES,
                "recovery_preparation_exhausted",
            )
        } else {
            (planner_config(), MAX_FINALIZER_ERRORS as u32, "route_admission")
        };
        let finalizer = MultiVenueFinalizer::new(vec![adapter.clone()], config)
            .unwrap()
            .with_recovery_sweep(Arc::new(MockTransferActions::new()), recovery_account());
        let watchdog = Arc::new(RecordingWatchdog::default());
        let mut agent = MockPipelineAgent::new();
        agent.expect_call_update::<Nat>().returning(|_, method, _| {
            assert_eq!(method, "icrc1_balance_of");
            Ok(TOTAL_PAY.into())
        });
        let stage = FinalizeStage::new(
            wal.clone(),
            Arc::new(finalizer),
            Arc::new(SimpleProfitCalculator),
            Arc::new(agent),
            Principal::anonymous(),
            0,
            0,
        )
        .with_trader(Principal::anonymous())
        .with_watchdog(watchdog.clone());
        assert!(stage.process(&()).await.unwrap().is_empty());
        assert_eq!(
            watchdog.alerts(),
            vec![("7".into(), "route_journal_unavailable".into())]
        );
        watchdog.0.lock().unwrap().clear();
        conn.batch_execute("DROP TRIGGER reject_all").unwrap();
        for attempt in 1..=limit {
            assert!(stage.process(&()).await.unwrap().is_empty());
            let mut row = wal.get_result("7").await.unwrap().unwrap();
            let meta = decode_receipt_wrapper(&row).unwrap().unwrap();
            assert!(meta.meta_v2.is_none());
            assert_eq!(meta.no_route_since, wrapper.no_route_since);
            assert_eq!(adapter.calls(), 0);
            if attempt < limit {
                assert_eq!(row.status, ResultStatus::FailedRetryable);
                assert!(watchdog.alerts().is_empty());
                if recovery {
                    assert_eq!(meta.recovery_preparation_failures, attempt);
                    row.updated_at = 0;
                    wal.upsert_result(row).await.unwrap();
                } else {
                    assert_eq!(row.error_count, attempt as i32);
                }
            } else {
                assert_eq!(row.status, ResultStatus::OperatorRequired);
                assert_eq!(watchdog.alerts(), vec![("7".into(), alert.into())]);
            }
        }
    }
}

#[tokio::test]
async fn recovery_preparation_failure_waits_across_restart_then_sweeps_once() {
    for expired in [false, true] {
        let wal = recovery_retry_wal(expired);
        wal.recovery_writes_to_fail.store(1, Ordering::SeqCst);
        let adapter = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
        let mut transfers = MockTransferActions::new();
        transfers.expect_transfer().times(1).returning(|_, _, amount| {
            assert_eq!(amount, Nat::from(TOTAL_PAY - 10_000));
            Ok("recovery-after-retry".to_string())
        });
        let transfers = Arc::new(transfers);
        let watchdog = Arc::new(RecordingWatchdog::default());
        let stage = recovery_retry_stage(wal.clone(), adapter.clone(), transfers.clone(), watchdog.clone());

        assert!(stage.process(&()).await.unwrap().is_empty());
        let failed = wal.row(7);
        let wrapper = decode_receipt_wrapper(&failed).unwrap().unwrap();
        assert_eq!(failed.status, ResultStatus::FailedRetryable);
        assert_eq!(
            failed.error_count,
            MAX_FINALIZER_ERRORS + 3,
            "route strikes do not spend this budget"
        );
        assert_eq!(failed.attempt, 0);
        assert_eq!(wrapper.recovery_preparation_failures, 1);
        assert!(wrapper.meta_v2.is_none(), "the failed write committed no transfer");
        assert_eq!(wrapper.no_route_since.is_some(), expired);
        assert!(watchdog.alerts().is_empty());
        drop(stage);

        let stage = recovery_retry_stage(wal.clone(), adapter.clone(), transfers, watchdog.clone());
        assert!(
            stage.process(&()).await.unwrap().is_empty(),
            "restarting must not bypass the wait"
        );
        assert_eq!(wal.row(7).updated_at, failed.updated_at);
        wal.update_row(7, |row| {
            row.updated_at = crate::utils::now_ts() - RECOVERY_PREPARATION_RETRY_SECS
        });
        let outcomes = stage.process(&()).await.unwrap();
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].formatted_status(), "Recovered");
        assert_eq!(wal.status(7), ResultStatus::Succeeded);
        let wrapper = decode_receipt_wrapper(&wal.row(7)).unwrap().unwrap();
        assert_eq!(wrapper.recovery_preparation_failures, 0);
        assert_eq!(wrapper.no_route_since, None);
        assert_eq!(adapter.calls(), 0);
        assert!(stage.process(&()).await.unwrap().is_empty());
        assert!(watchdog.alerts().is_empty());
    }
}

#[tokio::test]
async fn recovery_preparation_exhausts_its_own_budget_and_alerts_without_transfer() {
    use crate::operator::{OperatorConsole, OperatorDesk, ReconcileAction, ReconcileRequest};

    let wal = recovery_retry_wal(true);
    wal.recovery_writes_to_fail
        .store(MAX_RECOVERY_PREPARATION_FAILURES as usize, Ordering::SeqCst);
    let adapter = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let watchdog = Arc::new(RecordingWatchdog::default());
    let stage = recovery_retry_stage(wal.clone(), adapter.clone(), Arc::new(transfers), watchdog.clone());

    for failures in 1..=MAX_RECOVERY_PREPARATION_FAILURES {
        wal.make_retry_due(7);
        assert!(stage.process(&()).await.unwrap().is_empty());
        let row = wal.row(7);
        let wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
        assert_eq!(wrapper.recovery_preparation_failures, failures);
        assert!(wrapper.meta_v2.is_none());
        assert_eq!(row.error_count, MAX_FINALIZER_ERRORS + 3);
        if failures < MAX_RECOVERY_PREPARATION_FAILURES {
            assert_eq!(row.status, ResultStatus::FailedRetryable);
            assert!(watchdog.alerts().is_empty());
        } else {
            assert_eq!(row.status, ResultStatus::OperatorRequired);
        }
        assert!(
            stage.process(&()).await.unwrap().is_empty(),
            "a failure cannot be retried on the next cycle"
        );
        assert_eq!(
            wal.recovery_writes_to_fail.load(Ordering::SeqCst),
            (MAX_RECOVERY_PREPARATION_FAILURES - failures) as usize
        );
    }
    assert_eq!(
        watchdog.alerts(),
        vec![("7".to_string(), "recovery_preparation_exhausted".to_string())]
    );
    assert_eq!(adapter.previews(), 0);
    assert_eq!(adapter.calls(), 0);

    let desk = OperatorDesk::new(
        wal.clone(),
        Arc::new(MultiVenueFinalizer::new(vec![adapter], below_mexc_minimum_config()).unwrap()),
    );
    let request = |action, leg_id| ReconcileRequest {
        liq_id: "7".to_string(),
        action,
        leg_id,
    };
    let parked = wal.row(7);
    let report = desk.reconcile(request(ReconcileAction::Show, None)).await.unwrap();
    assert!(report.contains("no plan is saved"), "{report}");
    assert!(report.contains("No transfer was submitted"), "{report}");
    assert_eq!(
        wal.row(7).meta_json,
        parked.meta_json,
        "show preserves the retry budgets"
    );
    assert!(
        desk.reconcile(request(ReconcileAction::Release, Some("missing".to_string())))
            .await
            .is_err()
    );
    assert!(
        desk.reconcile(request(
            ReconcileAction::Answer(crate::outbound::driver::OperatorDecision::Absent),
            None,
        ))
        .await
        .is_err()
    );
    assert_eq!(wal.status(7), ResultStatus::OperatorRequired);

    let report = desk.reconcile(request(ReconcileAction::Release, None)).await.unwrap();
    assert!(report.contains("queued again"), "{report}");
    let released = wal.row(7);
    let wrapper = decode_receipt_wrapper(&released).unwrap().unwrap();
    assert_eq!(
        (released.status, released.error_count, released.attempt),
        (ResultStatus::Enqueued, 0, 0)
    );
    assert_eq!(released.last_error, None);
    assert_eq!(wrapper.no_route_since, None);
    assert_eq!(wrapper.recovery_preparation_failures, 0);
    assert_eq!(wrapper.last_retry_reason, None);
    assert!(wrapper.meta_v2.is_none());

    wal.recovery_writes_to_fail.store(1, Ordering::SeqCst);
    assert!(stage.process(&()).await.unwrap().is_empty());
    let retried = wal.row(7);
    assert_eq!(retried.status, ResultStatus::FailedRetryable);
    assert_eq!(
        decode_receipt_wrapper(&retried).unwrap().unwrap().recovery_preparation_failures,
        1
    );
}

#[tokio::test]
async fn losing_capacity_during_a_quote_leaves_no_claim_and_a_saved_route_resumes_without_a_balance_read() {
    use crate::liquidation::funding_policy::SelectedFunding;
    for funding in [
        SelectedFunding::Wallet,
        SelectedFunding::Supply {
            profile: Principal::management_canister(),
        },
    ] {
        for mut receipt in [receipt(), held_receipt(None)] {
            receipt.request.funding = funding;
            receipt.request.liquidation.collateral_share_receiver =
                receipt.liquidation_result.as_ref().unwrap().collateral_share_receiver;
            let file = tempfile::NamedTempFile::new().unwrap();
            let wal = Arc::new(crate::persistance::sqlite::SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
            let mut row = row_for_receipt(receipt.clone());
            if let Some(profile) = receipt.request.liquidation.collateral_share_receiver {
                let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
                let mut holding = crate::persistance::ShareHolding::new(
                    profile,
                    receipt.request.liquidation.collateral_pool_id,
                    TOTAL_PAY.into(),
                    0,
                );
                holding.withdrawn = TOTAL_PAY.into();
                holding.released_at = Some(1);
                meta.share_holding = Some(holding);
                encode_meta(&mut row, &meta).unwrap();
            }
            wal.upsert_result(row).await.unwrap();
            let mexc = Arc::new(ScriptedAdapter::new(
                MEXC_VENUE_ID,
                None,
                vec![VenueLegStatus::Running, VenueLegStatus::Completed],
            ));
            let mut agent = MockPipelineAgent::new();
            for balance in [TOTAL_PAY, 0, TOTAL_PAY, TOTAL_PAY] {
                agent
                    .expect_call_update::<Nat>()
                    .once()
                    .return_once(move |_, method, _| {
                        assert_eq!(method, "icrc1_balance_of");
                        Ok(balance.into())
                    });
            }
            let stage = FinalizeStage::new(
                wal.clone(),
                Arc::new(finalizer(vec![mexc.clone()])),
                Arc::new(SimpleProfitCalculator),
                Arc::new(agent),
                Principal::anonymous(),
                0,
                0,
            )
            .with_trader(Principal::anonymous());
            assert!(stage.process(&()).await.unwrap().is_empty());
            assert!(mexc.previews() > 0);
            assert_eq!(mexc.calls(), 0);
            let row = wal.get_result("7").await.unwrap().unwrap();
            let meta = decode_receipt_wrapper(&row).unwrap().unwrap();
            assert!(meta.meta_v2.is_none());
            assert!(meta.shortfall_since.is_some());
            assert_eq!(
                (row.status, row.error_count, row.attempt),
                (ResultStatus::Enqueued, 0, 0)
            );
            assert!(stage.process(&()).await.unwrap().is_empty());
            let row = wal.get_result("7").await.unwrap().unwrap();
            let meta = decode_receipt_wrapper(&row).unwrap().unwrap();
            assert!(meta.shortfall_since.is_none());
            assert!(meta.meta_v2.is_some());
            assert_eq!(mexc.calls(), 1);
            let quotes = mexc.previews();
            assert_eq!(stage.process(&()).await.unwrap().len(), 1);
            assert_eq!(mexc.previews(), quotes);
            assert_eq!(mexc.calls(), 2);
        }
    }
}

#[tokio::test]
async fn expired_route_search_sweeps_both_origins_once_without_more_quotes() {
    for mut receipt in [receipt(), held_receipt(None)] {
        receipt.request.liquidation.collateral_share_receiver =
            receipt.liquidation_result.as_ref().unwrap().collateral_share_receiver;
        let file = tempfile::NamedTempFile::new().unwrap();
        let wal = Arc::new(crate::persistance::sqlite::SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        let mut row = row_for_receipt(receipt.clone());
        let mut agent = MockPipelineAgent::new();
        {
            let mut wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
            agent.expect_call_update::<Nat>().times(2).returning(|_, method, _| {
                assert_eq!(method, "icrc1_balance_of");
                Ok(TOTAL_PAY.into())
            });
            if let Some(profile) = receipt.request.liquidation.collateral_share_receiver {
                let mut holding = crate::persistance::ShareHolding::new(
                    profile,
                    receipt.request.liquidation.collateral_pool_id,
                    Nat::from(TOTAL_PAY),
                    0,
                );
                holding.withdrawn = Nat::from(TOTAL_PAY);
                holding.arrived = Nat::from(TOTAL_PAY);
                holding.released_at = Some(crate::utils::now_ts() - 7_200);
                wrapper.share_holding = Some(holding);
            }
            wrapper.no_route_since = Some(crate::utils::now_ts() - 7_200);
            row.status = ResultStatus::FailedRetryable;
            row.error_count = MAX_FINALIZER_ERRORS;
            row.updated_at = crate::utils::now_ts();
            row.last_error = Some("Kraken unavailable".to_string());
            encode_meta(&mut row, &wrapper).unwrap();
        }
        wal.upsert_result(row).await.unwrap();
        let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
        let destination = recovery_account();
        let expected_destination = ic_ledger_types::AccountIdentifier::new(
            &destination.owner,
            &ic_ledger_types::Subaccount(destination.subaccount.unwrap()),
        )
        .to_hex();
        let observed_wal = wal.clone();
        let mut transfers = MockTransferActions::new();
        transfers
            .expect_transfer()
            .times(1)
            .returning(move |token, account, amount| {
                assert_eq!(token.symbol(), "ICP");
                assert_eq!(account, &ChainAccount::IcpLedger(expected_destination.clone()));
                assert_eq!(amount, Nat::from(TOTAL_PAY - 10_000));
                let row = futures::executor::block_on(observed_wal.get_result("7"))
                    .unwrap()
                    .unwrap();
                let wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
                let FinalizerMetaPayload::RecoverySweep(state) = wrapper.meta_v2.unwrap().payload else {
                    panic!("the recovery transfer must be committed before submission");
                };
                assert_eq!(state.status, RecoverySweepStatus::ReadyToSubmit);
                assert!(state.reason.contains("two hours"));
                Ok("timeout-recovery-block".to_string())
            });
        let finalizer = Arc::new(finalizer(vec![mexc.clone()]).with_recovery_sweep(Arc::new(transfers), destination));
        let stage = FinalizeStage::new(
            wal.clone(),
            finalizer,
            Arc::new(SimpleProfitCalculator),
            Arc::new(agent),
            Principal::anonymous(),
            5,
            120,
        )
        .with_trader(Principal::anonymous());

        let outcomes = stage.process(&()).await.expect("automatic recovery");
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].formatted_status(), "Recovered");
        let note = outcomes[0].note().unwrap();
        assert!(note.contains("two hours") && note.contains("Kraken unavailable"));
        assert!(note.contains("timeout-recovery-block"));
        assert_eq!(
            wal.get_result("7").await.unwrap().unwrap().status,
            ResultStatus::Succeeded
        );
        assert_eq!(mexc.previews(), 0, "no more route searches at the deadline");
        assert_eq!(mexc.calls(), 0);
        assert!(stage.process(&()).await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn seven_dollar_ckusdt_is_swept_from_trader_to_the_icrc_recovery_account() {
    const RECEIVED: u64 = 7_125_292;
    const TRANSFERRED: u64 = 7_115_292;
    let mut receipt = receipt();
    let collateral = ckusdt();
    receipt.request.collateral_asset = collateral.clone();
    receipt.request.ref_price = Nat::from(1_000_000_000_000_000_000_000_000_000u128);
    let swap = receipt.request.swap_args.as_mut().expect("swap request");
    swap.pay_asset = collateral.asset_id();
    swap.pay_amount = ChainTokenAmount::from_raw(collateral, Nat::from(RECEIVED));
    receipt
        .liquidation_result
        .as_mut()
        .expect("liquidation result")
        .amounts
        .collateral_received = Nat::from(RECEIVED);

    let wal = TestWal::with_receipt(&receipt);
    let destination = recovery_account();
    let expected_destination = destination;
    let mut transfers = MockTransferActions::new();
    transfers
        .expect_transfer()
        .withf(move |token, account, amount| {
            token.symbol() == "ckUSDT"
                && account == &ChainAccount::Icp(expected_destination)
                && amount == &Nat::from(TRANSFERRED)
        })
        .times(1)
        .returning(|_, _, _| Ok("ckusdt-recovery-block".to_string()));
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let mut config = planner_config();
    config.cex_min_exec_usd = 8.0;
    let finalizer = MultiVenueFinalizer::new(vec![mexc], config)
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), destination);

    let completed = finalizer.finalize(&wal, receipt).await.expect("sweep to recovery");

    assert!(completed.finalized);
    let state = committed_recovery_state(&wal);
    assert_eq!(state.amount.value, Nat::from(TRANSFERRED));
    assert_eq!(state.txid.as_deref(), Some("ckusdt-recovery-block"));
}

/// A ready transfer read back from the WAL is ambiguous: the process that wrote
/// it may have submitted it and died, or never reached the ledger at all. It is
/// never repeated automatically, whichever process finds it.
#[tokio::test]
async fn ready_recovery_sweep_loaded_from_the_wal_is_parked_without_transfer() {
    let receipt = receipt();
    let wal = TestWal::with_recovery_sweep(&receipt, RecoverySweepStatus::ReadyToSubmit);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let watchdog = Arc::new(RecordingWatchdog::default());

    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_watchdog(watchdog.clone())
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let result = finalizer.finalize(&wal, receipt).await.expect("park ambiguous sweep");

    assert!(result.operator_required);
    assert!(!result.finalized);
    let state = committed_recovery_state(&wal);
    assert_eq!(state.status, RecoverySweepStatus::OperatorRequired);
    assert!(state.txid.is_none());
    assert!(
        state.last_error.is_some(),
        "the ambiguity must be recorded for an operator"
    );
    // The alert has to name the liquidation an operator needs to reconcile.
    assert_eq!(
        watchdog.alerts(),
        vec![("recovery-7".to_string(), "recovery_transfer_reconciliation".to_string())]
    );
}

/// A completed sweep is terminal: reprocessing the row must not transfer twice.
#[tokio::test]
async fn completed_recovery_sweep_is_not_transferred_again() {
    let receipt = receipt();
    let wal = TestWal::with_recovery_sweep(&receipt, RecoverySweepStatus::Completed);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));

    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let result = finalizer.finalize(&wal, receipt).await.expect("terminal sweep");

    assert!(result.finalized);
    assert!(!result.operator_required);
    assert_eq!(result.unswapped, Some(UnswappedCollateral::Recovered));
    assert_eq!(committed_recovery_state(&wal).status, RecoverySweepStatus::Completed);
}

/// Collateral at or below its own transfer fee never moves, so the row says it was kept.
#[tokio::test]
async fn collateral_below_its_transfer_fee_is_kept_in_the_trader_account() {
    let mut receipt = receipt();
    // The ICP ledger fee is 10,000, so nothing is left to send.
    receipt
        .liquidation_result
        .as_mut()
        .expect("result")
        .amounts
        .collateral_received = Nat::from(10_000u64);
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let result = finalizer.finalize(&wal, receipt).await.expect("nothing to sweep");

    assert!(result.finalized);
    assert_eq!(result.unswapped, Some(UnswappedCollateral::Kept));
    assert!(
        result
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("stays in the trader account"))
    );
}

/// An error from the ledger may or may not have applied the transfer, so the
/// sweep is escalated rather than retried on the next cycle.
#[tokio::test]
async fn ambiguous_recovery_transfer_error_parks_the_sweep() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let watchdog = Arc::new(RecordingWatchdog::default());

    let mut transfers = MockTransferActions::new();
    transfers
        .expect_transfer()
        .times(1)
        .returning(|_, _, _| Err(TransferFailure::Ambiguous("ledger call timed out".to_string())));
    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_watchdog(watchdog.clone())
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let result = finalizer
        .finalize(&wal, receipt)
        .await
        .expect("park ambiguous transfer");

    assert!(result.operator_required);
    assert!(!result.finalized);
    let state = committed_recovery_state(&wal);
    assert_eq!(state.status, RecoverySweepStatus::OperatorRequired);
    let meta = wal.wrapper();
    let ledger = crate::liquidation::share_position_adapter::ledger_of(&meta.receipt.request.collateral_asset).unwrap();
    assert_eq!(
        crate::accounting::trader::debit(&meta, ledger),
        Some(Nat::from(TOTAL_PAY))
    );
    assert!(finalizer.finalize(&wal, meta.receipt).await.unwrap().operator_required);
    assert!(
        state
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("ledger call timed out")),
        "the ledger failure must survive for an operator: {:?}",
        state.last_error
    );
    assert!(
        state
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("may already have been applied")),
        "a lost answer must send the operator to compare balances: {:?}",
        state.last_error
    );
    assert_eq!(watchdog.alerts().len(), 1);
}

#[tokio::test]
async fn failed_journal_reads_and_writes_at_retry_exhaustion_preserve_an_uncertain_sweep() {
    for fail_reads in [false, true] {
        let saved = TestWal::with_recovery_sweep(&receipt(), RecoverySweepStatus::ReadyToSubmit).wrapper();
        let wal = Arc::new(BatchWal {
            fail_reads,
            ..BatchWal::new([receipt()])
        });
        wal.update_row(7, |row| {
            row.error_count = MAX_FINALIZER_ERRORS - 1;
            encode_meta(row, &saved).unwrap();
        });
        wal.recovery_writes_to_fail
            .store(usize::from(!fail_reads), Ordering::SeqCst);
        let stage = recovery_retry_stage(
            wal.clone(),
            Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, vec![])),
            Arc::new(MockTransferActions::new()),
            Arc::new(RecordingWatchdog::default()),
        );
        assert!(stage.process(&()).await.unwrap().is_empty());
        assert_eq!(wal.recovery_writes_to_fail.load(Ordering::SeqCst), 0);
        assert_eq!(wal.status(7), ResultStatus::OperatorRequired);
        let meta = decode_receipt_wrapper(&wal.row(7)).unwrap().unwrap();
        let ledger =
            crate::liquidation::share_position_adapter::ledger_of(&meta.receipt.request.collateral_asset).unwrap();
        assert_eq!(
            crate::accounting::trader::debit(&meta, ledger),
            Some(Nat::from(TOTAL_PAY))
        );
    }
}

/// A refusal the ledger decided is not ambiguous: nothing moved, and the
/// operator must not be sent to reconcile balances over it.
#[tokio::test]
async fn rejected_recovery_transfer_is_parked_as_having_moved_nothing() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let watchdog = Arc::new(RecordingWatchdog::default());

    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(1).returning(|_, _, _| {
        Err(TransferFailure::Rejected(
            "icp_transfer error: InsufficientFunds { balance: Tokens { e8s: 1 } }".to_string(),
        ))
    });
    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_watchdog(watchdog.clone())
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let result = finalizer.finalize(&wal, receipt).await.expect("park refused transfer");

    assert!(result.operator_required);
    let state = committed_recovery_state(&wal);
    assert_eq!(state.status, RecoverySweepStatus::Rejected);
    let meta = wal.wrapper();
    let ledger = crate::liquidation::share_position_adapter::ledger_of(&meta.receipt.request.collateral_asset).unwrap();
    assert_eq!(crate::accounting::trader::debit(&meta, ledger), Some(Nat::from(0u8)));
    let mut invalid = meta.clone();
    invalid.meta_v2.as_mut().unwrap().version += 1;
    assert_eq!(
        crate::accounting::trader::debit(&invalid, ledger),
        Some(Nat::from(TOTAL_PAY))
    );
    assert!(finalizer.finalize(&wal, meta.receipt).await.unwrap().operator_required);
    assert!(state.txid.is_none());
    let reported = state.last_error.expect("refusal must be recorded");
    assert!(
        reported.contains("InsufficientFunds"),
        "the ledger's reason must survive: {reported}"
    );
    assert!(
        reported.contains("moved nothing"),
        "a decided refusal must say the balance is intact: {reported}"
    );
    assert!(
        !reported.contains("may already have been applied"),
        "a decided refusal must not be reported as ambiguous: {reported}"
    );
    assert_eq!(watchdog.alerts().len(), 1);
}

/// A venue outage alongside a below-minimum venue must never be mistaken for
/// "this amount can never be traded". The planner's summary still contains the
/// below-minimum wording, so this is exactly the case that a text match on that
/// wording would sweep: the collateral would leave the swap path permanently
/// because ICPSwap happened to be down for a moment.
#[tokio::test]
async fn transient_icpswap_outage_below_minimum_is_retried_instead_of_swept() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(
        ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()).with_preview_failure("canister is out of cycles"),
    );
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let finalizer = MultiVenueFinalizer::new(vec![icpswap, mexc], below_mexc_minimum_config())
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let error = finalizer.finalize(&wal, receipt).await.expect_err("no route yet");

    // The wording a text match would have keyed on is present...
    assert!(
        error.message().contains("amount is below its minimum"),
        "expected the below-minimum wording to still appear: {error}"
    );
    // ...but the outage, not the amount, is what blocked the route.
    assert!(
        error.message().contains("canister is out of cycles"),
        "expected the outage to be reported: {error}"
    );
    assert!(
        matches!(error, FinalizerError::NoRoute(_)),
        "unexpected kind: {error:?}"
    );
    assert!(
        wal.wrapper().meta_v2.is_none(),
        "an outage must not commit a recovery sweep"
    );
}

/// Committed state this build cannot read is a code or config problem, not a
/// dead liquidation. Bumping the meta version — or tightening any invariant —
/// must not permanently fail rows whose venue legs may still hold funds; they
/// are parked for an operator, the way startup already handles this.
#[tokio::test]
async fn committed_state_this_build_cannot_read_is_parked_not_failed() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));

    // Commit a plan, then age it out from under the running binary.
    let finalizer = finalizer(vec![mexc.clone()]);
    let _ = finalizer.finalize(&wal, receipt.clone()).await;
    let mut wrapper = wal.wrapper();
    let meta = wrapper.meta_v2.as_mut().expect("committed meta_v2");
    meta.version = FINALIZER_META_V2_VERSION + 1;
    wal.replace_wrapper(&wrapper);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("unreadable committed state cannot be planned");

    assert!(
        matches!(error, FinalizerError::Unresumable(_)),
        "an unreadable row must be parked, not failed: {error:?}"
    );
    assert!(
        error.message().contains("cannot be read by this build"),
        "the reason must point at the binary, not the liquidation: {error}"
    );
}

/// A committed payload whose `kind` this build does not know decodes no better
/// than a version it cannot read: both mean the row's legs may hold funds this
/// binary cannot account for, so both must park rather than burn the retry
/// budget and fail permanently.
#[tokio::test]
async fn committed_payload_of_an_unknown_kind_is_parked_not_failed() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));

    let finalizer = finalizer(vec![mexc.clone()]);
    let _ = finalizer.finalize(&wal, receipt.clone()).await;

    // Stands in for a payload variant written by a newer binary and read back
    // after a rollback.
    let mut row = wal.row.lock().expect("WAL lock").clone().expect("WAL row");
    assert!(
        row.meta_json.contains("multi_venue_swap"),
        "expected a committed multi-venue payload to rewrite"
    );
    row.meta_json = row.meta_json.replace("multi_venue_swap", "some_future_venue_swap");
    *wal.row.lock().expect("WAL lock") = Some(row);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("an undecodable payload cannot be planned");

    assert!(
        matches!(error, FinalizerError::Unresumable(_)),
        "an undecodable row must be parked, not failed: {error:?}"
    );
    assert!(
        error.message().contains("cannot be read by this build"),
        "the reason must point at the binary, not the liquidation: {error}"
    );
}

/// A receipt that cannot be planned from is broken in a way no retry can
/// repair, so it must not spend the row's retry budget before saying so.
#[tokio::test]
async fn a_receipt_that_cannot_be_planned_from_fails_permanently_on_the_first_attempt() {
    let mut receipt = receipt();
    receipt.status = ExecutionStatus::SwapFailed("an earlier finalizer failure".to_string());
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![mexc.clone()]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("an unsuccessful execution cannot be planned");

    assert!(
        error.message().contains("receipt execution is not successful"),
        "the reason must survive: {error}"
    );
    assert!(matches!(error, FinalizerError::Permanent(_)), "unexpected kind: {error:?}");
    assert_eq!(mexc.previews(), 0, "no venue should be quoted for an unusable receipt");
    assert!(wal.wrapper().meta_v2.is_none(), "nothing may be committed");
}

#[tokio::test]
async fn below_minimum_route_without_recovery_runtime_is_terminal() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = MultiVenueFinalizer::new(vec![mexc], below_mexc_minimum_config()).expect("valid finalizer");

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("missing recovery runtime");
    assert!(error.message().contains("amount is below its minimum"));
    assert!(matches!(error, FinalizerError::Permanent(_)), "unexpected kind: {error:?}");
}

fn committed_state(wal: &TestWal) -> MultiVenueExecutionState {
    let meta = wal.wrapper().meta_v2.expect("committed meta_v2");
    let FinalizerMetaPayload::MultiVenueSwap(state) = meta.payload else {
        panic!("expected multi-venue state")
    };
    state
}

#[tokio::test]
async fn bad_debt_below_minimum_edge_never_advances_a_venue_leg() {
    let mut receipt = receipt();
    receipt.request.liquidation.buy_bad_debt = true;
    receipt
        .liquidation_result
        .as_mut()
        .expect("liquidation result")
        .amounts
        .debt_repaid = Nat::from(199_000_000u64);
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()));
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![icpswap.clone(), mexc.clone()]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("a bad-debt receipt does not bypass the swap edge floor");

    assert!(error.message().contains("below required 150 bps"));
    assert_eq!(icpswap.previews(), 1);
    // MEXC is tried under the same floor before the planner gives up (audit L11).
    assert_eq!(mexc.previews(), 1);
    assert_eq!(icpswap.calls(), 0);
    assert_eq!(mexc.calls(), 0);
    assert!(wal.wrapper().meta_v2.is_none(), "a rejected plan must not be committed");
}

/// A receipt of collateral that the bot held as supply shares and then withdrew.
fn held_receipt(debt_repaid: Option<u64>) -> ExecutionReceipt {
    let mut receipt = receipt();
    let liquidation = receipt.liquidation_result.as_mut().expect("liquidation result");
    liquidation.collateral_share_receiver = Some(Principal::management_canister());
    if let Some(debt_repaid) = debt_repaid {
        liquidation.amounts.debt_repaid = Nat::from(debt_repaid);
    }
    receipt
}

/// Every quote gives 200M for 250M of debt, which is -2,000 bps and below the -500 floor.
/// The price can change, so neither origin goes to the recovery account, and no venue swaps the row.
#[tokio::test]
async fn collateral_below_its_floor_is_retried_and_not_swept_for_both_origins() {
    let mut token_payout = receipt();
    token_payout
        .liquidation_result
        .as_mut()
        .expect("liquidation result")
        .amounts
        .debt_repaid = Nat::from(250_000_000u64);
    for mut receipt in [token_payout, held_receipt(Some(250_000_000))] {
        receipt.request.liquidation.buy_bad_debt = true;
        let wal = TestWal::with_receipt(&receipt);
        let icpswap = Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()));
        let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
        let mut transfers = MockTransferActions::new();
        transfers.expect_transfer().times(0);
        let config = IcpswapFirstPlannerConfig {
            bad_debt_min_net_edge_bps: -500,
            ..planner_config()
        };
        let finalizer = MultiVenueFinalizer::new(vec![icpswap.clone(), mexc.clone()], config)
            .expect("valid finalizer")
            .with_recovery_sweep(Arc::new(transfers), recovery_account());

        let error = finalizer
            .finalize(&wal, receipt)
            .await
            .expect_err("no route clears the floor");

        assert!(matches!(error, FinalizerError::NoRoute(_)), "{error:?}");
        // Both venues gave a price, and the bot used neither.
        assert_eq!(icpswap.previews(), 1);
        assert_eq!(mexc.previews(), 1);
        assert_eq!(icpswap.calls() + mexc.calls(), 0);
        assert!(
            wal.wrapper().meta_v2.is_none(),
            "neither a swap plan nor a recovery sweep is committed"
        );
    }
}

#[tokio::test]
async fn held_collateral_in_profit_is_planned_for_a_swap() {
    let receipt = held_receipt(None);
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()));
    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let finalizer = MultiVenueFinalizer::new(vec![icpswap], planner_config())
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    finalizer.finalize(&wal, receipt).await.expect("a swap plan");

    let meta = wal.wrapper().meta_v2.expect("committed meta_v2");
    assert!(matches!(meta.payload, FinalizerMetaPayload::MultiVenueSwap(_)));
}

/// MEXC is below the floor, but Kraken gives no price.
/// An outage is not evidence, so the row gets a new try, not a sweep.
#[tokio::test]
async fn held_collateral_is_not_swept_while_a_later_venue_is_unavailable() {
    let mut receipt = held_receipt(Some(250_000_000));
    receipt.request.liquidation.buy_bad_debt = true;
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()));
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let kraken =
        Arc::new(ScriptedAdapter::new("kraken", None, Vec::new()).with_preview_failure("order book read failed"));
    let mut transfers = MockTransferActions::new();
    transfers.expect_transfer().times(0);
    let config = IcpswapFirstPlannerConfig {
        bad_debt_min_net_edge_bps: -500,
        ..planner_config()
    };
    let finalizer = MultiVenueFinalizer::new(vec![icpswap.clone(), mexc.clone(), kraken.clone()], config)
        .expect("valid finalizer")
        .with_recovery_sweep(Arc::new(transfers), recovery_account());

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("no route clears the floor yet");

    assert!(matches!(error, FinalizerError::NoRoute(_)), "{error:?}");
    assert_eq!(mexc.previews(), 1);
    assert_eq!(kraken.previews(), 1);
    assert_eq!(icpswap.calls() + mexc.calls(), 0);
    assert!(
        wal.wrapper().meta_v2.is_none(),
        "neither a swap plan nor a recovery sweep is committed"
    );
}

/// Bad debt repays more than the collateral is worth by construction, so a
/// non-negative floor strands it forever. A negative floor opts into recycling
/// that collateral, and applies only to rows actually bought as bad debt.
#[tokio::test]
async fn a_negative_bad_debt_floor_recycles_collateral_a_positive_one_strands() {
    async fn plan_with(bad_debt_floor: i32, buy_bad_debt: bool) -> Result<FinalizerResult, FinalizerError> {
        let mut receipt = receipt();
        receipt.request.liquidation.buy_bad_debt = buy_bad_debt;
        receipt
            .liquidation_result
            .as_mut()
            .expect("liquidation result")
            .amounts
            .debt_repaid = Nat::from(199_000_000u64);
        let wal = TestWal::with_receipt(&receipt);
        let icpswap = Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()));
        let config = IcpswapFirstPlannerConfig {
            bad_debt_min_net_edge_bps: bad_debt_floor,
            ..planner_config()
        };
        let finalizer = MultiVenueFinalizer::new(vec![icpswap], config).expect("valid finalizer");
        finalizer.finalize(&wal, receipt).await
    }

    // The row from the existing test: underwater, and rejected while the
    // bad-debt floor still demands a profit.
    let error = plan_with(150, true).await.expect_err("a positive floor strands it");
    assert!(error.message().contains("below required 150 bps"));

    // The same row clears once the floor states how much shortfall may recycle.
    plan_with(-6000, true).await.expect("a negative floor recycles it");

    // A normal liquidation is untouched by the bad-debt floor: it keeps being
    // measured against min_net_edge_bps, so it is still rejected.
    let error = plan_with(-6000, false)
        .await
        .expect_err("a profitable-liquidation row keeps its own floor");
    assert!(error.message().contains("below required 150 bps"));
}

#[tokio::test]
async fn global_bad_debt_mode_reuses_the_existing_floor_for_normal_settlement() {
    for (enabled, row_bad_debt, debt, accepted) in [
        (false, false, 200_000_000u64, false),
        (true, false, 200_000_000, true),
        (true, false, 200_000_001, false),
        (false, true, 200_000_000, true),
        (true, true, 200_000_000, true),
        (false, false, 180_000_000, true),
    ] {
        let mut receipt = receipt();
        receipt.request.liquidation.buy_bad_debt = row_bad_debt;
        let amounts = &mut receipt.liquidation_result.as_mut().expect("liquidation result").amounts;
        // The adapter returns twice the collateral, so this quotes 190M units.
        amounts.collateral_received = Nat::from(95_000_000u64);
        amounts.debt_repaid = Nat::from(debt);
        let wal = TestWal::with_receipt(&receipt);
        let adapter = Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()));
        let config = IcpswapFirstPlannerConfig {
            buy_bad_debt: enabled,
            settlement_min_net_edge_bps: Some(-150),
            bad_debt_min_net_edge_bps: -500,
            ..planner_config()
        };
        let finalizer = MultiVenueFinalizer::new(vec![adapter.clone()], config).expect("valid finalizer");
        let result = finalizer.finalize(&wal, receipt).await;
        if accepted {
            result.expect("settlement clears its floor");
            let state = committed_state(&wal);
            let floor = if enabled || row_bad_debt { -500 } else { -150 };
            assert_eq!(state.plan.enforced_min_net_edge_bps, Some(floor));
        } else {
            let error = result.expect_err("settlement below its floor");
            assert!(error.message().contains("below required"));
            assert_eq!(adapter.calls(), 0);
            assert!(wal.wrapper().meta_v2.is_none());
        }
    }
}

#[tokio::test]
async fn commits_plan_before_effects_and_journals_legs_in_vector_order() {
    let receipt = receipt();
    let wal = Arc::new(TestWal::with_receipt(&receipt));
    let mut wrapper = wal.wrapper();
    wrapper.no_route_since = Some(crate::utils::now_ts() - 7_190);
    wal.replace_wrapper(&wrapper);
    let icpswap = Arc::new(ScriptedAdapter::new(
        ICPSWAP_VENUE_ID,
        Some(TOTAL_PAY / 2),
        vec![VenueLegStatus::Completed],
    ));
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::Running, VenueLegStatus::Completed],
    ));
    icpswap.observe(&wal);
    mexc.observe(&wal);
    let finalizer = finalizer(vec![icpswap.clone(), mexc.clone()]);

    let first = finalizer
        .finalize(wal.as_ref(), receipt.clone())
        .await
        .expect("first cycle");
    assert!(!first.finalized);
    assert_eq!(
        icpswap.observed_statuses.lock().expect("statuses lock").as_slice(),
        &[vec![VenueLegStatus::Planned, VenueLegStatus::Planned]]
    );
    assert_eq!(
        mexc.observed_statuses.lock().expect("statuses lock").as_slice(),
        &[vec![VenueLegStatus::Completed, VenueLegStatus::Planned]]
    );
    let first_state = committed_state(&wal);
    assert_eq!(
        wal.wrapper().no_route_since,
        None,
        "committed work clears the search deadline"
    );
    assert_eq!(first_state.legs[0].status, VenueLegStatus::Completed);
    assert_eq!(first_state.legs[1].status, VenueLegStatus::Running);
    assert_eq!(first_state.outcome, MultiVenueExecutionOutcome::Running);
    let allocations = first_state
        .legs
        .iter()
        .map(|leg| leg.request.pay_amount.value.clone())
        .collect::<Vec<_>>();

    let second = finalizer.finalize(wal.as_ref(), receipt).await.expect("second cycle");
    assert!(second.finalized);
    let aggregate = second.swap_result.expect("split result should be aggregated");
    assert_eq!(aggregate.pay_amount, Nat::from(TOTAL_PAY));
    assert_eq!(aggregate.receive_amount, Nat::from(TOTAL_PAY * 2));
    assert_eq!(
        aggregate.legs.iter().map(|leg| leg.venue.as_str()).collect::<Vec<_>>(),
        vec![ICPSWAP_VENUE_ID, MEXC_VENUE_ID]
    );
    assert_eq!(icpswap.calls(), 1);
    assert_eq!(mexc.calls(), 2);
    let second_state = committed_state(&wal);
    assert_eq!(second_state.outcome, MultiVenueExecutionOutcome::Completed);
    assert_eq!(
        second_state
            .legs
            .iter()
            .map(|leg| leg.request.pay_amount.value.clone())
            .collect::<Vec<_>>(),
        allocations
    );
}

#[tokio::test]
async fn operator_required_mexc_leg_is_parked_across_restarts() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::OperatorRequired],
    ));
    let watchdog = Arc::new(RecordingWatchdog::default());
    let finalizer = MultiVenueFinalizer::new(vec![mexc.clone()], planner_config())
        .expect("valid MEXC-only finalizer")
        .with_watchdog(watchdog.clone());

    assert!(
        !finalizer
            .finalize(&wal, receipt.clone())
            .await
            .expect("first cycle")
            .finalized
    );

    // `meta_v2` is authoritative even if stale legacy fields coexist in the
    // wrapper, which also makes this restart precedence explicit.
    let mut row = wal.row.lock().expect("WAL lock").clone().expect("WAL row");
    let mut wrapper = decode_receipt_wrapper(&row)
        .expect("decode wrapper")
        .expect("wrapper exists");
    wrapper.meta = vec![1];
    wrapper.venue_execution = Some(VenueExecutionState {
        venue: ICPSWAP_VENUE_ID.to_string(),
        state: serde_json::json!({ "stale": true }),
    });
    encode_meta(&mut row, &wrapper).expect("encode wrapper");
    *wal.row.lock().expect("WAL lock") = Some(row);

    assert!(
        !finalizer
            .finalize(&wal, receipt)
            .await
            .expect("restart cycle")
            .finalized
    );
    assert_eq!(mexc.calls(), 1);
    assert_eq!(mexc.recovery_calls(), 0);
    assert_eq!(
        watchdog.0.lock().expect("watchdog lock").as_slice(),
        &[("7:mexc-0".to_string(), "venue_reconciliation".to_string())]
    );
    assert!(matches!(
        committed_state(&wal).outcome,
        MultiVenueExecutionOutcome::OperatorRequired { .. }
    ));
}

#[tokio::test]
async fn operator_alerts_distinguish_liquidations_with_the_same_leg_id() {
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::OperatorRequired, VenueLegStatus::OperatorRequired],
    ));
    let watchdog = Arc::new(RecordingWatchdog::default());
    let finalizer = MultiVenueFinalizer::new(vec![mexc.clone()], planner_config())
        .expect("valid finalizer")
        .with_watchdog(watchdog.clone());

    for liquidation_id in [1721, 1722] {
        let receipt = receipt_with_id(liquidation_id);
        let wal = TestWal::with_receipt(&receipt);
        finalizer.finalize(&wal, receipt.clone()).await.expect("park leg");
        finalizer.finalize(&wal, receipt).await.expect("poll parked leg");
    }

    assert_eq!(mexc.calls(), 2);
    assert_eq!(
        watchdog.alerts(),
        vec![
            ("1721:mexc-0".to_string(), "venue_reconciliation".to_string()),
            ("1722:mexc-0".to_string(), "venue_reconciliation".to_string()),
        ]
    );
}

#[tokio::test]
async fn a_parked_leg_does_not_freeze_a_still_running_sibling() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    // A split plan where ICPSwap parks for reconciliation while the MEXC leg
    // still has an open order. Parking the row here would stop the daemon from
    // ever polling that order again.
    let icpswap = Arc::new(ScriptedAdapter::new(
        ICPSWAP_VENUE_ID,
        Some(TOTAL_PAY / 2),
        vec![VenueLegStatus::OperatorRequired],
    ));
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::Running, VenueLegStatus::Completed],
    ));
    let finalizer = finalizer(vec![icpswap.clone(), mexc.clone()]);

    let first = finalizer.finalize(&wal, receipt.clone()).await.expect("first cycle");
    assert!(
        !first.operator_required,
        "a runnable sibling must keep the row in the pending queue"
    );
    assert!(!first.finalized);
    assert_eq!(committed_state(&wal).outcome, MultiVenueExecutionOutcome::Running);

    // Once the sibling reaches a terminal status the parked leg surfaces.
    let second = finalizer.finalize(&wal, receipt).await.expect("second cycle");
    assert!(second.operator_required);
    assert_eq!(mexc.calls(), 2, "the running leg keeps being driven");
    assert_eq!(icpswap.calls(), 1, "the parked leg is never re-advanced");
    assert!(matches!(
        committed_state(&wal).outcome,
        MultiVenueExecutionOutcome::OperatorRequired { .. }
    ));
}

#[tokio::test]
async fn permanent_failure_is_not_readvanced_or_rerouted() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(
        ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, vec![VenueLegStatus::FailedPermanent])
            .with_retryable_errors(vec![Some("deposit outcome could not be proven".to_string())]),
    );
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![icpswap.clone(), mexc.clone()]);

    let first_error = finalizer
        .finalize(&wal, receipt.clone())
        .await
        .expect_err("permanent failure");
    assert!(matches!(first_error, FinalizerError::Permanent(_)), "unexpected kind: {first_error:?}");
    assert!(first_error.message().contains("icpswap-0: deposit outcome could not be proven"));
    finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("restart remains failed");
    assert_eq!(icpswap.calls(), 1);
    assert_eq!(mexc.calls(), 0);
    assert!(matches!(
        committed_state(&wal).outcome,
        MultiVenueExecutionOutcome::PartialRecovered { .. }
    ));
}

#[tokio::test]
async fn a_leg_that_met_only_a_route_minimum_is_a_bad_debt_floor() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(
        ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, vec![VenueLegStatus::FailedPermanent])
            .with_failure(VenueLegFailure::BelowMinimum),
    );
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![icpswap, mexc]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("nothing was swapped");

    // The stage accepts this for a bad-debt row and fails it otherwise.
    assert!(
        matches!(error, FinalizerError::BadDebtAmountFloor(_)),
        "unexpected kind: {error:?}"
    );
    assert_eq!(
        committed_state(&wal).legs[0].failure,
        Some(VenueLegFailure::BelowMinimum)
    );
}

#[tokio::test]
async fn partial_recovery_still_reports_the_completed_leg_proceeds() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    // A split plan where ICPSwap completes and MEXC fails permanently.
    let icpswap = Arc::new(ScriptedAdapter::new(
        ICPSWAP_VENUE_ID,
        Some(TOTAL_PAY / 2),
        vec![VenueLegStatus::Completed],
    ));
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::FailedPermanent],
    ));
    let finalizer = finalizer(vec![icpswap.clone(), mexc.clone()]);

    let result = finalizer
        .finalize(&wal, receipt)
        .await
        .expect("partial recovery keeps the completed proceeds");

    let state = committed_state(&wal);
    assert!(matches!(
        state.outcome,
        MultiVenueExecutionOutcome::PartialRecovered { .. }
    ));
    // The permanent failure is reported as context, not as a lost execution.
    assert!(result.finalized);
    assert!(!result.operator_required);
    assert!(
        result
            .reason
            .as_deref()
            .is_some_and(|reason| reason.contains("failed permanently"))
    );
    let aggregate = result.swap_result.expect("completed leg proceeds are aggregated");
    assert_eq!(aggregate.pay_amount, Nat::from(TOTAL_PAY / 2));
    assert_eq!(
        aggregate.legs.iter().map(|leg| leg.venue.as_str()).collect::<Vec<_>>(),
        vec![ICPSWAP_VENUE_ID]
    );
}

#[tokio::test]
async fn failed_icpswap_leg_does_not_prevent_the_split_mexc_leg_from_completing() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(ScriptedAdapter::new(
        ICPSWAP_VENUE_ID,
        Some(TOTAL_PAY / 2),
        vec![VenueLegStatus::FailedPermanent],
    ));
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::Completed],
    ));
    let finalizer = finalizer(vec![icpswap.clone(), mexc.clone()]);

    let result = finalizer
        .finalize(&wal, receipt)
        .await
        .expect("the completed MEXC proceeds should finish the partial result");

    assert!(result.finalized);
    assert!(!result.operator_required);
    assert_eq!(icpswap.calls(), 1);
    assert_eq!(mexc.calls(), 1);
    assert!(matches!(
        committed_state(&wal).outcome,
        MultiVenueExecutionOutcome::PartialRecovered { .. }
    ));
    let aggregate = result.swap_result.expect("completed MEXC result");
    assert_eq!(aggregate.pay_amount, Nat::from(TOTAL_PAY / 2));
    assert_eq!(
        aggregate.legs.iter().map(|leg| leg.venue.as_str()).collect::<Vec<_>>(),
        vec![MEXC_VENUE_ID]
    );
}

#[tokio::test]
async fn committed_legacy_state_is_rejected_without_being_upgraded() {
    let receipt = receipt();
    let mut wrapper = LiqMetaWrapper {
        receipt: receipt.clone(),
        meta: vec![1],
        finalizer_decision: None,
        profit_snapshot: None,
        venue_execution: None,
        meta_v2: None,
        share_holding: None,
        shortfall_since: None,
        no_route_since: None,
        recovery_preparation_failures: 0,
        last_retry_reason: None,
    };
    wrapper.venue_execution = Some(VenueExecutionState {
        venue: MEXC_VENUE_ID.to_string(),
        state: serde_json::json!({ "step": "deposit" }),
    });
    let wal = TestWal::with_wrapper(wrapper);
    let adapter = Arc::new(ScriptedAdapter::new(
        ICPSWAP_VENUE_ID,
        None,
        vec![VenueLegStatus::Completed],
    ));
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![adapter.clone(), mexc.clone()]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("legacy state must be rejected");
    assert!(matches!(error, FinalizerError::Permanent(_)), "unexpected kind: {error:?}");
    assert_eq!(adapter.calls(), 0);
    assert_eq!(mexc.calls(), 0);
    assert!(wal.wrapper().meta_v2.is_none());
}

#[tokio::test]
async fn a_checkpoint_the_parent_refuses_fails_the_row_permanently() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap =
        Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, vec![VenueLegStatus::Running]).with_foreign_checkpoint());
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![icpswap, mexc]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("a foreign checkpoint can never be applied");

    // The adapter hands back only text; the decision comes from the checkpoint.
    assert!(
        matches!(error, FinalizerError::Permanent(_)),
        "unexpected kind: {error:?}"
    );
    assert!(
        error.message().contains("adapter returned venue `elsewhere`"),
        "{error}"
    );
}

#[tokio::test]
async fn adapter_error_is_persisted_before_retry_backoff_is_requested() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(
        ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, vec![VenueLegStatus::Running])
            .with_retryable_errors(vec![Some("temporary pool outage".to_string())]),
    );
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![icpswap, mexc]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("operational error should reach FinalizeStage backoff");

    // The leg has begun, so the venue may already hold the funds. The error
    // stays retryable, but is tagged so that exhausting the retry budget parks
    // the row for an operator instead of failing it permanently.
    assert!(matches!(error, FinalizerError::VenueCustody(_)), "unexpected kind: {error:?}");
    let state = committed_state(&wal);
    assert_eq!(state.legs[0].status, VenueLegStatus::Running);
    assert_eq!(state.legs[0].last_error.as_deref(), Some("temporary pool outage"));
}

/// A failure raised before any leg leaves `Planned` cannot have moved funds, so
/// it must stay an ordinary retryable error whose budget still ends in a
/// permanent failure rather than an operator park.
#[tokio::test]
async fn error_before_any_leg_starts_is_not_tagged_as_holding_custody() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let icpswap = Arc::new(
        ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()).with_advance_failure("venue dispatch failed"),
    );
    let mexc = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let finalizer = finalizer(vec![icpswap, mexc]);

    let error = finalizer
        .finalize(&wal, receipt)
        .await
        .expect_err("a structural adapter failure reaches FinalizeStage");

    assert!(matches!(error, FinalizerError::Retryable(_)), "unexpected kind: {error:?}");
    assert_eq!(committed_state(&wal).legs[0].status, VenueLegStatus::Planned);
}

#[tokio::test]
async fn mexc_only_registry_commits_a_single_mexc_leg() {
    let receipt = receipt();
    let wal = TestWal::with_receipt(&receipt);
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::Completed],
    ));
    let finalizer = MultiVenueFinalizer::new(vec![mexc], planner_config()).expect("valid finalizer");

    let result = finalizer.finalize(&wal, receipt).await.expect("MEXC execution");

    assert!(result.finalized);
    let state = committed_state(&wal);
    assert_eq!(state.plan.strategy_id, "icpswap_first");
    assert_eq!(state.legs.len(), 1);
    assert_eq!(state.legs[0].venue_id, MEXC_VENUE_ID);
}

#[tokio::test]
async fn retryable_mexc_row_does_not_block_the_next_liquidation_in_the_finalize_batch() {
    const RETRYING_ID: u128 = 801;
    const SUCCEEDING_ID: u128 = 802;
    let wal = Arc::new(BatchWal::new([
        receipt_with_id(RETRYING_ID),
        receipt_with_id(SUCCEEDING_ID),
    ]));
    let mexc = Arc::new(
        ScriptedAdapter::new(
            MEXC_VENUE_ID,
            None,
            vec![VenueLegStatus::Running, VenueLegStatus::Completed],
        )
        .with_retryable_errors(vec![Some("temporary MEXC outage".to_string()), None]),
    );
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    let outcomes = stage.process(&()).await.expect("the finalize batch should continue");

    assert_eq!(wal.status(RETRYING_ID), ResultStatus::FailedRetryable);
    assert_eq!(wal.status(SUCCEEDING_ID), ResultStatus::Succeeded);
    assert_eq!(mexc.calls(), 2);
    assert_eq!(outcomes.len(), 1);
    assert_eq!(
        outcomes[0]
            .execution_receipt
            .liquidation_result
            .as_ref()
            .expect("successful liquidation result")
            .id,
        SUCCEEDING_ID
    );
}

#[tokio::test]
async fn operator_required_mexc_row_does_not_block_the_next_liquidation_in_the_finalize_batch() {
    const PARKED_ID: u128 = 803;
    const SUCCEEDING_ID: u128 = 804;
    let wal = Arc::new(BatchWal::new([
        receipt_with_id(PARKED_ID),
        receipt_with_id(SUCCEEDING_ID),
    ]));
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::OperatorRequired, VenueLegStatus::Completed],
    ));
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    let outcomes = stage.process(&()).await.expect("the finalize batch should continue");

    assert_eq!(wal.status(PARKED_ID), ResultStatus::OperatorRequired);
    assert_eq!(wal.status(SUCCEEDING_ID), ResultStatus::Succeeded);
    assert_eq!(mexc.calls(), 2);
    assert_eq!(outcomes.len(), 1);
    assert_eq!(
        outcomes[0]
            .execution_receipt
            .liquidation_result
            .as_ref()
            .expect("successful liquidation result")
            .id,
        SUCCEEDING_ID
    );
}

#[tokio::test]
async fn retryable_mexc_row_resumes_its_committed_plan_after_backoff() {
    const LIQUIDATION_ID: u128 = 805;
    let wal = Arc::new(BatchWal::new([receipt_with_id(LIQUIDATION_ID)]));
    let mexc = Arc::new(
        ScriptedAdapter::new(
            MEXC_VENUE_ID,
            None,
            vec![VenueLegStatus::Running, VenueLegStatus::Completed],
        )
        .with_retryable_errors(vec![Some("temporary MEXC outage".to_string()), None]),
    );
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    assert!(stage.process(&()).await.expect("first finalize cycle").is_empty());
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::FailedRetryable);
    let committed_before_retry = wal.committed_state(LIQUIDATION_ID);
    wal.make_retry_due(LIQUIDATION_ID);

    let outcomes = stage.process(&()).await.expect("retry cycle");

    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::Succeeded);
    assert_eq!(outcomes.len(), 1);
    assert_eq!(mexc.calls(), 2);
    assert_eq!(mexc.previews(), 1, "a committed retry must not quote or plan again");
    let completed = wal.committed_state(LIQUIDATION_ID);
    assert_eq!(completed.plan, committed_before_retry.plan);
    assert_eq!(
        completed
            .legs
            .iter()
            .map(|leg| (&leg.leg_id, &leg.venue_id, &leg.request.pay_amount))
            .collect::<Vec<_>>(),
        committed_before_retry
            .legs
            .iter()
            .map(|leg| (&leg.leg_id, &leg.venue_id, &leg.request.pay_amount))
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn reenqueuing_the_parent_row_does_not_rearm_an_operator_required_mexc_leg() {
    const LIQUIDATION_ID: u128 = 806;
    let wal = Arc::new(BatchWal::new([receipt_with_id(LIQUIDATION_ID)]));
    let mexc = Arc::new(
        ScriptedAdapter::new(
            MEXC_VENUE_ID,
            None,
            vec![VenueLegStatus::OperatorRequired, VenueLegStatus::Completed],
        )
        .with_recovery_progresses(vec![VenueLegStatus::Running]),
    );
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    assert!(stage.process(&()).await.expect("parking cycle").is_empty());
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::OperatorRequired);
    assert_eq!(mexc.calls(), 1);

    wal.update_row(LIQUIDATION_ID, |row| row.status = ResultStatus::Enqueued);
    assert!(stage.process(&()).await.expect("polling cycle").is_empty());
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::OperatorRequired);
    assert_eq!(mexc.recovery_calls(), 0);
    assert_eq!(mexc.calls(), 1);
    assert_eq!(mexc.previews(), 1);
}

#[tokio::test]
async fn reconcile_answers_a_parked_leg_and_queues_the_row_again() {
    use crate::{operator::OperatorDesk, outbound::driver::OperatorDecision};
    use crate::operator::{OperatorConsole, ReconcileAction, ReconcileRequest};
    const LIQUIDATION_ID: u128 = 809;
    let wal = Arc::new(BatchWal::new([receipt_with_id(LIQUIDATION_ID)]));
    let mexc = Arc::new(
        ScriptedAdapter::new(
            MEXC_VENUE_ID,
            None,
            vec![VenueLegStatus::OperatorRequired, VenueLegStatus::Running],
        )
        .with_operator_question("did send x land?"),
    );
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer.clone(),
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );
    let desk = OperatorDesk::new(wal.clone(), finalizer);
    let request = |action| ReconcileRequest {
        liq_id: LIQUIDATION_ID.to_string(),
        leg_id: None,
        action,
    };

    assert!(stage.process(&()).await.expect("parking cycle").is_empty());
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::OperatorRequired);

    let report = desk.reconcile(request(ReconcileAction::Show)).await.expect("show");
    assert!(report.contains("question: did send x land?"), "{report}");
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::OperatorRequired, "show changes nothing");

    let error = desk.reconcile(request(ReconcileAction::Release)).await.unwrap_err();
    assert!(error.contains("waits for an answer"), "{error}");
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::OperatorRequired);

    wal.update_row(LIQUIDATION_ID, |row| row.error_count = MAX_FINALIZER_ERRORS - 1);
    let report = desk
        .reconcile(request(ReconcileAction::Answer(OperatorDecision::Absent)))
        .await
        .expect("answer");
    assert!(report.contains("queued again"), "{report}");
    assert_eq!(wal.status(LIQUIDATION_ID), ResultStatus::Enqueued);
    assert_eq!(
        wal.row(LIQUIDATION_ID).error_count,
        0,
        "a release starts a new error budget"
    );

    // The next finalize cycle advances the released leg.
    stage.process(&()).await.expect("released cycle");
    assert_eq!(mexc.calls(), 2);
    assert_ne!(wal.status(LIQUIDATION_ID), ResultStatus::OperatorRequired);
    let error = desk.reconcile(request(ReconcileAction::Release)).await.unwrap_err();
    assert!(error.contains("not parked"), "{error}");
}

/// A budget parks the row while its leg still runs. A release must give the row
/// fresh error and attempt budgets, or the cap parks it again at once.
#[tokio::test]
async fn reconcile_releases_a_row_parked_by_a_budget() {
    use crate::operator::{OperatorConsole, OperatorDesk, ReconcileAction, ReconcileRequest};
    const LIQUIDATION_ID: u128 = 810;
    let wal = Arc::new(BatchWal::new([receipt_with_id(LIQUIDATION_ID)]));
    let mexc = Arc::new(ScriptedAdapter::new(
        MEXC_VENUE_ID,
        None,
        vec![VenueLegStatus::Running, VenueLegStatus::Running],
    ));
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer.clone(),
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );
    let desk = OperatorDesk::new(wal.clone(), finalizer);
    let request = |action| ReconcileRequest {
        liq_id: LIQUIDATION_ID.to_string(),
        leg_id: None,
        action,
    };

    stage.process(&()).await.expect("first cycle");
    wal.update_row(LIQUIDATION_ID, |row| {
        row.status = ResultStatus::OperatorRequired;
        row.attempt = MAX_FINALIZER_ATTEMPTS;
        row.error_count = MAX_FINALIZER_ERRORS;
        let mut wrapper = decode_receipt_wrapper(row).unwrap().unwrap();
        wrapper.no_route_since = Some(crate::utils::now_ts() - 7_200);
        wrapper.recovery_preparation_failures = MAX_RECOVERY_PREPARATION_FAILURES;
        wrapper.last_retry_reason = Some(crate::persistance::FinalizerRetryReason::RecoveryPreparation);
        encode_meta(row, &wrapper).unwrap();
    });

    let report = desk.reconcile(request(ReconcileAction::Show)).await.expect("show");
    assert!(report.contains("no leg is parked"), "{report}");

    let report = desk
        .reconcile(request(ReconcileAction::Release))
        .await
        .expect("release");
    assert!(report.contains("queued again"), "{report}");
    let row = wal.row(LIQUIDATION_ID);
    assert_eq!(
        (row.status, row.error_count, row.attempt),
        (ResultStatus::Enqueued, 0, 0)
    );
    let wrapper = decode_receipt_wrapper(&row).unwrap().unwrap();
    assert_eq!(wrapper.no_route_since, None);
    assert_eq!(wrapper.recovery_preparation_failures, 0);
    assert_eq!(wrapper.last_retry_reason, None);

    stage.process(&()).await.expect("released cycle");
    assert_eq!(mexc.calls(), 2, "the released row is worked again");
}

#[tokio::test]
async fn operator_required_isolated_icpswap_row_does_not_block_the_next_batch_row() {
    const PARKED_ID: u128 = 807;
    const SUCCEEDING_ID: u128 = 808;
    let wal = Arc::new(BatchWal::new([
        receipt_with_id(PARKED_ID),
        receipt_with_id(SUCCEEDING_ID),
    ]));
    let icpswap = Arc::new(ScriptedAdapter::new(
        ICPSWAP_VENUE_ID,
        None,
        vec![VenueLegStatus::OperatorRequired, VenueLegStatus::Completed],
    ));
    let finalizer = Arc::new(
        MultiVenueFinalizer::new(vec![icpswap.clone()], planner_config()).expect("valid ICPSwap-only finalizer"),
    );
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    let outcomes = stage.process(&()).await.expect("the next ICPSwap row should continue");

    assert_eq!(wal.status(PARKED_ID), ResultStatus::OperatorRequired);
    assert_eq!(wal.status(SUCCEEDING_ID), ResultStatus::Succeeded);
    assert_eq!(icpswap.calls(), 2);
    assert_eq!(outcomes.len(), 1);
    assert_eq!(
        outcomes[0]
            .execution_receipt
            .liquidation_result
            .as_ref()
            .expect("successful liquidation result")
            .id,
        SUCCEEDING_ID
    );
}

#[tokio::test]
async fn mexc_custody_row_exhausting_retries_parks_without_blocking_the_next_batch_row() {
    const EXHAUSTED_ID: u128 = 809;
    const SUCCEEDING_ID: u128 = 810;
    let wal = Arc::new(BatchWal::new([
        receipt_with_id(EXHAUSTED_ID),
        receipt_with_id(SUCCEEDING_ID),
    ]));
    let mexc = Arc::new(
        ScriptedAdapter::new(
            MEXC_VENUE_ID,
            None,
            vec![
                VenueLegStatus::Running,
                VenueLegStatus::Completed,
                VenueLegStatus::Running,
            ],
        )
        .with_retryable_errors(vec![
            Some("first retryable MEXC failure".to_string()),
            None,
            Some("last retryable MEXC failure".to_string()),
        ]),
    );
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    // The first pass commits both plans; the second spends the last strike
    // on the committed custody row.
    let outcomes = stage.process(&()).await.expect("the first pass should continue");
    assert_eq!(wal.status(SUCCEEDING_ID), ResultStatus::Succeeded);
    assert_eq!(outcomes.len(), 1);
    wal.update_row(EXHAUSTED_ID, |row| row.error_count = MAX_FINALIZER_ERRORS - 1);
    wal.make_retry_due(EXHAUSTED_ID);
    let outcomes = stage.process(&()).await.expect("failure-limit batch should continue");

    assert_eq!(wal.status(EXHAUSTED_ID), ResultStatus::OperatorRequired);
    assert_eq!(mexc.calls(), 3);
    assert!(outcomes.is_empty());
}

/// Review finding 7: strikes from route searches that found nothing must not
/// make the first real error of a newly committed plan park the row.
#[tokio::test]
async fn a_committed_plan_drops_the_route_search_strikes() {
    const ROW_ID: u128 = 811;
    let wal = Arc::new(BatchWal::new([receipt_with_id(ROW_ID)]));
    wal.update_row(ROW_ID, |row| row.error_count = MAX_FINALIZER_ERRORS - 1);
    let mexc = Arc::new(
        ScriptedAdapter::new(MEXC_VENUE_ID, None, vec![VenueLegStatus::Running])
            .with_retryable_errors(vec![Some("one transient read failure".to_string())]),
    );
    let finalizer = Arc::new(MultiVenueFinalizer::new(vec![mexc.clone()], planner_config()).expect("valid finalizer"));
    let stage = FinalizeStage::new(
        wal.clone(),
        finalizer,
        Arc::new(SimpleProfitCalculator),
        Arc::new(MockPipelineAgent::new()),
        Principal::anonymous(),
        1,
        60,
    );

    stage.process(&()).await.expect("the batch should continue");

    assert_eq!(wal.status(ROW_ID), ResultStatus::FailedRetryable);
    let mut strikes = 0;
    wal.update_row(ROW_ID, |row| strikes = row.error_count);
    assert_eq!(strikes, 1, "only the error after the commit counts");
}

mod share_row_reconcile {
    use super::*;
    use crate::operator::{ReconcileAction, ReconcileRequest};
    use crate::outbound::driver::OperatorDecision;
    use crate::persistance::{OpenWithdraw, ShareHolding};

    fn parked(wrapper: LiqMetaWrapper) -> TestWal {
        let wal = TestWal::with_wrapper(wrapper);
        {
            let mut guard = wal.row.lock().expect("WAL lock");
            let row = guard.as_mut().expect("WAL row");
            row.status = ResultStatus::OperatorRequired;
            row.last_error = Some("parked".to_string());
        }
        wal
    }

    fn status(wal: &TestWal) -> ResultStatus {
        wal.row.lock().expect("WAL lock").as_ref().expect("WAL row").status
    }

    fn request(receipt: &ExecutionReceipt, action: ReconcileAction) -> ReconcileRequest {
        ReconcileRequest {
            liq_id: liq_id_from_receipt(receipt).expect("liquidation id"),
            leg_id: None,
            action,
        }
    }

    fn one_venue_finalizer() -> MultiVenueFinalizer {
        finalizer(vec![Arc::new(ScriptedAdapter::new(ICPSWAP_VENUE_ID, None, Vec::new()))])
    }

    fn share_request_receipt() -> ExecutionReceipt {
        let mut receipt = receipt();
        receipt.request.liquidation.collateral_share_receiver = Some(Principal::anonymous());
        receipt
    }

    fn unknown_withdraw() -> OpenWithdraw {
        OpenWithdraw::Submitting {
            amount: Nat::from(40_000u64),
            shares_before: Nat::from(777u64),
            expiry_timestamp: Some(61),
            after_index: 5,
            at: 1,
        }
    }

    fn parked_holding(open: Option<OpenWithdraw>) -> (ExecutionReceipt, TestWal) {
        let receipt = share_request_receipt();
        let mut holding = ShareHolding::new(Principal::anonymous(), Principal::anonymous(), Nat::from(TOTAL_PAY), 1);
        holding.open = open;
        holding.next_try_at = i64::MAX;
        let wal = parked(LiqMetaWrapper {
            share_holding: Some(holding),
            ..LiqMetaWrapper::new(receipt.clone())
        });
        (receipt, wal)
    }

    #[tokio::test]
    async fn closing_a_missing_payout_retires_only_dust_without_confirmed_proceeds() {
        let limit = share_request_receipt().request.collateral_asset.fee() * 10u8;
        let desk = one_venue_finalizer();
        for (rest, arrived, retire) in [
            (Nat::default(), 0u8, true),
            (limit.clone() - 1u8, 0, true),
            (limit.clone(), 0, true),
            (limit.clone() + 1u8, 0, false),
            (limit, 5, false),
        ] {
            let (receipt, wal) = parked_holding(Some(OpenWithdraw::Accepted {
                amount: 40_000u64.into(),
                outflow_id: "outflow-7".into(),
                after_index: 5,
                at: 1,
            }));
            let mut wrapper = wal.wrapper();
            let holding = wrapper.share_holding.as_mut().unwrap();
            holding.withdrawn = 40_000u64.into();
            holding.seized = holding.withdrawn.clone() + rest.clone();
            holding.arrived = arrived.into();
            wal.replace_wrapper(&wrapper);
            let close = ReconcileAction::ClosePayout("combined in block 42".into());
            desk.reconcile(&wal, &request(&receipt, close)).await.unwrap();
            let holding = wal.wrapper().share_holding.unwrap();
            assert!(holding.open.is_none());
            assert_eq!(holding.unresolved_payouts.len(), 1);
            if retire {
                assert_eq!(status(&wal), ResultStatus::FailedPermanent);
                assert_eq!(holding.remaining(), 0u8);
                assert_eq!(holding.written_off, rest);
            } else {
                assert_eq!(status(&wal), ResultStatus::HeldAsShares);
                assert_eq!(holding.remaining(), rest);
                assert_eq!(holding.next_try_at, 0);
            }
        }
    }

    #[tokio::test]
    async fn show_keeps_the_reason_and_amount_after_closing_a_share_payout() {
        let amount = Nat::from(40_000u64);
        let (receipt, wal) = parked_holding(Some(OpenWithdraw::Accepted {
            amount: amount.clone(),
            outflow_id: "outflow-7".into(),
            after_index: 5,
            at: 1,
        }));
        let desk = one_venue_finalizer();
        let close = ReconcileAction::ClosePayout("combined in block 42".into());
        desk.reconcile(&wal, &request(&receipt, close)).await.unwrap();
        let report = desk
            .reconcile(&wal, &request(&receipt, ReconcileAction::Show))
            .await
            .unwrap();
        let shown = ChainTokenAmount::from_raw(receipt.request.collateral_asset, amount).formatted();
        assert!(report.contains(&format!("closed payout outflow-7 of {shown}")));
        assert!(report.contains("combined in block 42"));
    }

    #[tokio::test]
    async fn release_retries_a_parked_token_verification_without_confirming_the_payment() {
        let mut fallback = share_request_receipt();
        let mut result = fallback.liquidation_result.take().unwrap();
        result.collateral_asset = AssetType::CkAsset(Principal::from_text(ICP_LEDGER_PRINCIPAL).unwrap());
        result.collateral_tx.tx_id = Some("123".into());
        let receipt = ExecutionReceipt::from_result(fallback.request, result);
        let mut wrapper = LiqMetaWrapper::new(receipt.clone());
        wrapper.last_retry_reason = Some(crate::persistance::FinalizerRetryReason::RecoveryPreparation);
        let wal = parked(wrapper);
        one_venue_finalizer()
            .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
            .await
            .unwrap();
        assert_eq!(status(&wal), ResultStatus::Enqueued);
        assert!(wal.wrapper().meta_v2.is_none());
    }

    /// Refuses a release when a mismatch has no token recovery in progress.
    #[tokio::test]
    async fn a_release_of_a_payout_mismatch_row_is_refused_and_the_row_stays_parked() {
        use crate::liquidation::collateral_payout_utils::CollateralPayoutError;

        let credited = Principal::management_canister();
        for mismatch in [
            CollateralPayoutError::MissingShareProfile,
            CollateralPayoutError::WrongProfile {
                requested: Principal::anonymous(),
                credited,
            },
        ] {
            let mut receipt = share_request_receipt();
            receipt.status = ExecutionStatus::CollateralPayoutMismatch(mismatch);
            let wal = parked(LiqMetaWrapper::new(receipt.clone()));
            let finalizer = one_venue_finalizer();

            let report = finalizer
                .reconcile(&wal, &request(&receipt, ReconcileAction::Show))
                .await
                .expect("show");
            assert!(report.contains("cannot be released"), "{report}");

            let error = finalizer
                .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
                .await
                .expect_err("the release is refused");
            assert!(
                error.contains(&receipt.request.liquidation.receiver_address.to_text()),
                "{error}"
            );
            assert_eq!(status(&wal), ResultStatus::OperatorRequired);
        }
    }

    #[tokio::test]
    async fn a_release_puts_held_shares_back_to_the_withdraw_step() {
        let (receipt, wal) = parked_holding(None);
        let finalizer = one_venue_finalizer();

        let report = finalizer
            .reconcile(&wal, &request(&receipt, ReconcileAction::Show))
            .await
            .expect("show");
        assert!(report.contains("held as shares"), "{report}");
        assert_eq!(status(&wal), ResultStatus::OperatorRequired, "show changes nothing");

        finalizer
            .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
            .await
            .expect("release");
        assert_eq!(status(&wal), ResultStatus::HeldAsShares);
        assert_eq!(wal.wrapper().share_holding.expect("share holding").next_try_at, 0);
    }

    #[tokio::test]
    async fn release_restarts_only_an_unattributed_initial_share_lookup() {
        for (withdrawn, shares, expected) in [(0u8, None, None), (1, None, Some(99)), (0, Some(50u8), Some(99))] {
            let (receipt, wal) = parked_holding(None);
            let mut wrapper = wal.wrapper();
            let holding = wrapper.share_holding.as_mut().unwrap();
            holding.share_event_cursor = Some(99);
            holding.withdrawn = withdrawn.into();
            holding.earmarked_shares = shares.map(Nat::from);
            wal.replace_wrapper(&wrapper);
            one_venue_finalizer()
                .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
                .await
                .unwrap();
            let holding = wal.wrapper().share_holding.unwrap();
            assert_eq!(holding.share_event_cursor, expected);
            assert_eq!(holding.held_since, 1);
            assert_eq!(holding.withdrawn, withdrawn);
            assert_eq!(holding.earmarked_shares, shares.map(Nat::from));
            assert_eq!(status(&wal), ResultStatus::HeldAsShares);
        }
    }

    /// A share row parked after failed recovery writes keeps an old deadline. The release must clear it,
    /// or the next finalize run would sweep the row without a new route search.
    #[tokio::test]
    async fn a_release_of_a_share_row_clears_its_route_deadline_and_retry_counters() {
        use crate::persistance::FinalizerRetryReason;

        let (receipt, wal) = parked_holding(None);
        let mut wrapper = wal.wrapper();
        wrapper.no_route_since = Some(crate::utils::now_ts() - 7_200);
        wrapper.recovery_preparation_failures = 5;
        wrapper.last_retry_reason = Some(FinalizerRetryReason::RecoveryPreparation);
        wal.replace_wrapper(&wrapper);
        assert!(wal.wrapper().route_search_expired(crate::utils::now_ts()));

        one_venue_finalizer()
            .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
            .await
            .expect("release");

        let released = wal.wrapper();
        assert_eq!(status(&wal), ResultStatus::HeldAsShares);
        assert_eq!(released.no_route_since, None);
        assert_eq!(released.recovery_preparation_failures, 0);
        assert_eq!(released.last_retry_reason, None);
        assert!(!released.route_search_expired(crate::utils::now_ts()));
    }

    /// A plain release would let the bot withdraw again, but the first withdraw possibly ran.
    #[tokio::test]
    async fn a_withdraw_with_an_unknown_outcome_needs_an_answer() {
        let (receipt, wal) = parked_holding(Some(unknown_withdraw()));
        let error = one_venue_finalizer()
            .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
            .await
            .unwrap_err();
        assert!(error.contains("--landed"), "{error}");
        assert_eq!(status(&wal), ResultStatus::OperatorRequired);
        assert_eq!(
            wal.wrapper().share_holding.expect("share holding").open,
            Some(unknown_withdraw())
        );
    }

    #[tokio::test]
    async fn the_answer_absent_drops_the_withdraw_and_keeps_the_whole_amount_held() {
        let (receipt, wal) = parked_holding(Some(unknown_withdraw()));
        one_venue_finalizer()
            .reconcile(
                &wal,
                &request(&receipt, ReconcileAction::Answer(OperatorDecision::Absent)),
            )
            .await
            .expect("absent");
        let holding = wal.wrapper().share_holding.expect("share holding");
        assert_eq!(status(&wal), ResultStatus::HeldAsShares);
        assert_eq!(holding.open, None);
        assert_eq!(holding.remaining(), Nat::from(TOTAL_PAY));
    }

    #[tokio::test]
    async fn landed_without_evidence_keeps_the_withdrawal_parked() {
        let (receipt, wal) = parked_holding(Some(unknown_withdraw()));
        let answer = ReconcileAction::Answer(OperatorDecision::Landed {
            receipt: "withdraw_9".to_string(),
        });
        one_venue_finalizer()
            .reconcile(&wal, &request(&receipt, answer))
            .await
            .unwrap_err();
        let holding = wal.wrapper().share_holding.expect("share holding");
        assert_eq!(status(&wal), ResultStatus::OperatorRequired);
        assert_eq!(holding.withdrawn, 0u8);
        assert_eq!(holding.open, Some(unknown_withdraw()));
    }

    /// The amount already left the position. Thus a release waits for the payout, without a new withdraw.
    #[tokio::test]
    async fn a_release_of_a_late_payout_waits_for_it_again() {
        let late = OpenWithdraw::Accepted {
            outflow_id: "withdraw_3".to_string(),
            amount: Nat::from(40_000u64),
            after_index: 5,
            at: 1,
        };
        let (receipt, wal) = parked_holding(Some(late));
        one_venue_finalizer()
            .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
            .await
            .expect("release");
        let holding = wal.wrapper().share_holding.expect("share holding");
        assert_eq!(status(&wal), ResultStatus::HeldAsShares);
        assert!(matches!(
            holding.open,
            Some(OpenWithdraw::Accepted { ref outflow_id, at, .. }) if outflow_id == "withdraw_3" && at > 1
        ));
    }

    #[tokio::test]
    async fn a_release_queues_a_row_whose_share_flag_the_canister_ignored() {
        let receipt = share_request_receipt();
        let wal = parked(LiqMetaWrapper::new(receipt.clone()));
        let finalizer = one_venue_finalizer();

        let report = finalizer
            .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
            .await
            .expect("release");
        let receiver = receipt.request.liquidation.receiver_address;
        assert!(
            report.contains(&format!("requested token receiver {receiver}")),
            "{report}"
        );
        assert!(report.contains("swaps spend collateral from Trader"), "{report}");
        assert_eq!(status(&wal), ResultStatus::Enqueued);
    }

    #[tokio::test]
    async fn a_token_row_with_legacy_execution_is_not_released_as_unplanned() {
        let receipt = receipt();
        for has_venue_state in [false, true] {
            let mut wrapper = LiqMetaWrapper::new(receipt.clone());
            if has_venue_state {
                wrapper.venue_execution = Some(VenueExecutionState {
                    venue: MEXC_VENUE_ID.to_string(),
                    state: serde_json::json!({}),
                });
            } else {
                wrapper.meta = vec![1];
            }
            let wal = parked(wrapper);
            let error = one_venue_finalizer()
                .reconcile(&wal, &request(&receipt, ReconcileAction::Release))
                .await
                .unwrap_err();
            assert!(error.contains("no multi-venue swap state"), "{error}");
            assert_eq!(status(&wal), ResultStatus::OperatorRequired);
        }
    }
}

#[tokio::test]
async fn releasing_a_trader_shortfall_requeues_only_the_swap() {
    use crate::operator::{ReconcileAction, ReconcileRequest};

    let mut receipt = held_receipt(None);
    receipt.request.liquidation.collateral_share_receiver = Some(Principal::management_canister());
    let wal = BatchWal::new([receipt.clone()]);
    wal.update_row(7, |row| {
        let mut meta = decode_receipt_wrapper(row).unwrap().unwrap();
        let mut holding = crate::persistance::ShareHolding::new(
            Principal::management_canister(),
            receipt.request.liquidation.collateral_pool_id,
            TOTAL_PAY.into(),
            0,
        );
        holding.withdrawn = TOTAL_PAY.into();
        meta.shortfall_since = Some(1);
        meta.share_holding = Some(holding);
        row.status = ResultStatus::OperatorRequired;
        encode_meta(row, &meta).unwrap();
    });
    let venue = Arc::new(ScriptedAdapter::new(MEXC_VENUE_ID, None, Vec::new()));
    let request = ReconcileRequest {
        liq_id: "7".into(),
        leg_id: None,
        action: ReconcileAction::Release,
    };
    finalizer(vec![venue]).reconcile(&wal, &request).await.unwrap();
    let row = wal.row(7);
    assert_eq!(row.status, ResultStatus::Enqueued);
    let holding = decode_receipt_wrapper(&row).unwrap().unwrap().share_holding.unwrap();
    assert_eq!(holding.withdrawn, TOTAL_PAY);
    assert_eq!(decode_receipt_wrapper(&row).unwrap().unwrap().shortfall_since, None);
}
