use std::{
    future::Future,
    panic::AssertUnwindSafe,
    sync::Arc,
    thread::{self, JoinHandle},
    time::Duration,
};

use futures::{FutureExt, StreamExt, stream};
use ic_agent::Agent;
use prettytable::{Cell, Row, Table, format};
use tokio::time::{sleep, timeout};
use tracing::{error, info, warn};

use crate::{
    finalizers::{
        liquidation_outcome::LiquidationOutcome, multi_venue::MultiVenueFinalizer,
        profit_calculator::SimpleProfitCalculator,
    },
    liquidation::{
        intent_recovery::{IntentRecovery, bounded},
        supply_service::SupplyOperations,
    },
    persistance::sqlite::SqliteWalStore,
    stage::PipelineStage,
    stages::{
        executor::ExecutionStatus,
        export::ExportStage,
        finalize::FinalizeStage,
        settlement_watcher::SettlementWatcher,
        share_withdraw_watcher::ShareWithdrawWatcher,
    },
    watchdog::{Watchdog, WatchdogEvent},
};

const EXECUTION_WORKER_POLL_INTERVAL: Duration = Duration::from_secs(2);
const EXECUTION_WORKER_PANIC_DELAY: Duration = Duration::from_secs(1);
const SETTLEMENT_STAGE_TIMEOUT: Duration = Duration::from_secs(120);
const SHARE_WITHDRAW_STAGE_TIMEOUT: Duration = Duration::from_secs(120);
const SUPPLY_OPERATIONS_TIMEOUT: Duration = Duration::from_secs(90);
const INTENT_RECOVERY_INTERVAL: Duration = Duration::from_secs(10);
const FINALIZER_STAGE_TIMEOUT: Duration = Duration::from_secs(300);
const EXPORT_STAGE_TIMEOUT: Duration = Duration::from_secs(20);
const LIQUIDATION_NOTIFY_STAGE_TIMEOUT: Duration = Duration::from_secs(10);
const LIQUIDATION_NOTIFY_CONCURRENCY: usize = 4;

pub(crate) type RuntimeFinalizer = FinalizeStage<MultiVenueFinalizer, SqliteWalStore, SimpleProfitCalculator, Agent>;
pub(crate) type RuntimeSettlementWatcher = SettlementWatcher<Agent, SqliteWalStore>;
pub(crate) type RuntimeShareWithdrawWatcher = ShareWithdrawWatcher<SqliteWalStore>;
pub(crate) type RuntimeIntentRecovery = IntentRecovery<Agent, SqliteWalStore>;

/// Starts venue execution on a dedicated OS thread with its own Tokio runtime.
///
/// Discovery and liquidation submission must remain responsive while a venue
/// performs slow network or consensus round trips. The WAL is the durable
/// handoff between those paths, so the worker needs no in-memory work queue.
pub(crate) fn spawn_execution_worker(
    finalizer: Arc<RuntimeFinalizer>,
    wal: Arc<SqliteWalStore>,
    settlement: Arc<RuntimeSettlementWatcher>,
    share_withdrawals: Arc<RuntimeShareWithdrawWatcher>,
    supply_operations: Arc<SupplyOperations>,
    intent_recovery: Arc<RuntimeIntentRecovery>,
    exporter: Arc<ExportStage>,
    enabled_venues: Vec<String>,
    icpswap_mnemonic: Arc<str>,
    slack_watchdog: Option<Arc<dyn Watchdog>>,
    ui_enabled: bool,
) -> Result<JoinHandle<()>, String> {
    let runtime = build_execution_runtime()?;
    spawn_runtime_thread(
        runtime,
        run_execution_worker(
            finalizer,
            wal,
            settlement,
            share_withdrawals,
            supply_operations,
            intent_recovery,
            exporter,
            enabled_venues,
            icpswap_mnemonic,
            slack_watchdog,
            ui_enabled,
        ),
    )
}

fn build_execution_runtime() -> Result<tokio::runtime::Runtime, String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("failed to initialize execution worker runtime: {error}"))
}

fn spawn_runtime_thread<F>(runtime: tokio::runtime::Runtime, worker: F) -> Result<JoinHandle<()>, String>
where
    F: Future<Output = ()> + Send + 'static,
{
    thread::Builder::new()
        .name("liquidation-execution".to_string())
        .spawn(move || runtime.block_on(worker))
        .map_err(|error| format!("failed to spawn execution worker thread: {error}"))
}

async fn run_execution_worker(
    finalizer: Arc<RuntimeFinalizer>,
    wal: Arc<SqliteWalStore>,
    settlement: Arc<RuntimeSettlementWatcher>,
    share_withdrawals: Arc<RuntimeShareWithdrawWatcher>,
    supply_operations: Arc<SupplyOperations>,
    intent_recovery: Arc<RuntimeIntentRecovery>,
    exporter: Arc<ExportStage>,
    enabled_venues: Vec<String>,
    icpswap_mnemonic: Arc<str>,
    slack_watchdog: Option<Arc<dyn Watchdog>>,
    ui_enabled: bool,
) {
    loop {
        match crate::commands::liquidation_loop::park_unresumable_committed_rows(
            wal.as_ref(),
            &enabled_venues,
            &icpswap_mnemonic,
        )
        .await
        {
            Ok(()) => break,
            Err(error) => {
                error!("Execution WAL startup recovery failed; retrying: {error}");
                sleep(EXECUTION_WORKER_PANIC_DELAY).await;
            }
        }
    }

    let payout_recovery = supply_operations.clone();
    let alerts = slack_watchdog.clone().unwrap_or_else(crate::watchdog::noop_watchdog);
    tokio::spawn(poll_stage("payout recovery", SUPPLY_OPERATIONS_TIMEOUT, move || {
        let service = payout_recovery.clone();
        let alerts = alerts.clone();
        async move { service.recover_payouts(alerts.as_ref()).await }
    }));
    let supply_recovery = supply_operations.clone();
    tokio::spawn(async move {
        let mut cursor = 0;
        loop {
            if let Err(error) = supply_recovery.recover_holding_scope(&mut cursor).await {
                warn!("Liquidation holding scope recovery failed: {error:#}");
            }
            sleep(INTENT_RECOVERY_INTERVAL).await;
        }
    });
    // Checks ingress independently of venue settlement because replicas can discard the reply.
    tokio::spawn(poll_interrupted_supply_liquidations(intent_recovery.clone()));
    let fees = exporter.clone();
    tokio::spawn(async move {
        loop {
            let fees = fees.clone();
            let wal = wal.clone();
            match tokio::task::spawn_blocking(move || fees.export_refill_fees(&wal)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => warn!("Refill fee export failed: {error:#}"),
                Err(error) => warn!("Refill fee export task failed: {error}"),
            }
            sleep(Duration::from_secs(60)).await;
        }
    });
    tokio::spawn(async move {
        loop {
            recover_interrupted_liquidations(intent_recovery.as_ref()).await;
            sleep(INTENT_RECOVERY_INTERVAL).await;
        }
    });
    tokio::spawn(poll_stage("manual supply", SUPPLY_OPERATIONS_TIMEOUT, move || {
        let service = supply_operations.clone();
        async move { service.tick().await }
    }));
    tokio::spawn(poll_stage(
        "share withdrawals",
        SHARE_WITHDRAW_STAGE_TIMEOUT,
        move || {
            let service = share_withdrawals.clone();
            async move { service.tick().await }
        },
    ));
    loop {
        let cycle = run_execution_cycle(
            finalizer.as_ref(),
            settlement.as_ref(),
            exporter.as_ref(),
            slack_watchdog.as_ref(),
            ui_enabled,
        );

        if AssertUnwindSafe(cycle).catch_unwind().await.is_err() {
            error!("Execution worker cycle panicked; recovering and continuing");
            sleep(EXECUTION_WORKER_PANIC_DELAY).await;
            continue;
        }

        sleep(EXECUTION_WORKER_POLL_INTERVAL).await;
    }
}

async fn poll_interrupted_supply_liquidations(recovery: Arc<RuntimeIntentRecovery>) {
    loop {
        match AssertUnwindSafe(recovery.resolve_ambiguous_supply())
            .catch_unwind()
            .await
        {
            Ok(Ok(summary)) if summary.recovered + summary.failed != 0 => info!(
                recovered = summary.recovered,
                failed = summary.failed,
                open = summary.open,
                "Interrupted supply liquidations checked"
            ),
            Ok(Ok(_)) => {}
            Ok(Err(error)) => warn!("Recovery of interrupted supply liquidations failed: {error:#}"),
            Err(_) => error!("Supply recovery panicked and will reload saved operations"),
        }
        sleep(INTENT_RECOVERY_INTERVAL).await;
    }
}

/// Looks for the results of liquidation calls whose answer the bot did not get. A failure only logs.
async fn recover_interrupted_liquidations(recovery: &RuntimeIntentRecovery) {
    match AssertUnwindSafe(recovery.resolve_ambiguous()).catch_unwind().await {
        Ok(Ok(summary)) if summary.recovered + summary.failed + summary.open != 0 => info!(
            recovered = summary.recovered,
            failed = summary.failed,
            open = summary.open,
            "Interrupted liquidation calls checked"
        ),
        Ok(Ok(_)) => {}
        Ok(Err(error)) => warn!("Recovery of interrupted liquidation calls failed: {error}"),
        Err(_) => error!("Wallet recovery panicked and will reload saved operations"),
    }
}

/// Runs one worker at a time and resumes from the journal after errors or timeouts.
async fn poll_stage<F, E>(name: &'static str, budget: Duration, tick: impl Fn() -> F)
where
    F: Future<Output = Result<(), E>>,
    E: std::fmt::Display,
{
    loop {
        worker_step(name, budget, async { tick().await }).await;
        sleep(EXECUTION_WORKER_POLL_INTERVAL).await;
    }
}

async fn worker_step<E: std::fmt::Display>(
    name: &'static str,
    budget: Duration,
    work: impl Future<Output = Result<(), E>>,
) {
    match bounded(budget, work).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!(name, %error, "Worker step failed"),
        Err(error) => error!(name, "Worker {error} and will reload saved operations"),
    }
}

async fn run_execution_cycle(
    finalizer: &RuntimeFinalizer,
    settlement: &RuntimeSettlementWatcher,
    exporter: &ExportStage,
    slack_watchdog: Option<&Arc<dyn Watchdog>>,
    ui_enabled: bool,
) {
    match timeout(SETTLEMENT_STAGE_TIMEOUT, settlement.tick()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!("Execution worker settlement sweep failed: {error}"),
        Err(_) => error!(
            timeout_ms = SETTLEMENT_STAGE_TIMEOUT.as_millis() as u64,
            "Execution worker settlement sweep timed out"
        ),
    }

    let outcomes = match timeout(FINALIZER_STAGE_TIMEOUT, finalizer.process(&())).await {
        Ok(Ok(results)) => results,
        Ok(Err(error)) => {
            error!("Execution worker finalizer failed: {error}");
            return;
        }
        Err(_) => {
            error!(
                timeout_ms = FINALIZER_STAGE_TIMEOUT.as_millis() as u64,
                "Execution worker finalizer timed out"
            );
            return;
        }
    };

    if outcomes.is_empty() {
        return;
    }

    match timeout(EXPORT_STAGE_TIMEOUT, exporter.process(&outcomes)).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => warn!("Failed to export execution results: {error}"),
        Err(_) => error!(
            timeout_ms = EXPORT_STAGE_TIMEOUT.as_millis() as u64,
            "Execution result export timed out"
        ),
    }

    log_execution_results(&outcomes);

    if timeout(
        LIQUIDATION_NOTIFY_STAGE_TIMEOUT,
        notify_liquidation_outcomes(slack_watchdog, &outcomes),
    )
    .await
    .is_err()
    {
        error!(
            timeout_ms = LIQUIDATION_NOTIFY_STAGE_TIMEOUT.as_millis() as u64,
            "Execution outcome notifications timed out"
        );
    }

    if ui_enabled {
        print_execution_results(outcomes);
    }
}

/// Returns `shares` when the liquidation paid the collateral as supply shares that the bot withdrew later, else `tokens`.
fn collateral_payout(outcome: &LiquidationOutcome) -> &'static str {
    let as_shares = outcome
        .execution_receipt
        .liquidation_result
        .as_ref()
        .is_some_and(|liquidation| liquidation.collateral_share_receiver.is_some());
    if as_shares { "shares" } else { "tokens" }
}

/// Structured per-outcome logs consumed by journald/OTEL and auditor tooling.
fn log_execution_results(results: &[LiquidationOutcome]) {
    let success_count = results
        .iter()
        .filter(|result| matches!(result.status, ExecutionStatus::Success))
        .count();

    info!(
        outcome_count = results.len(),
        success_count,
        failed_count = results.len() - success_count,
        "Liquidation outcomes finalized"
    );

    for result in results {
        let liquidation_id = result
            .execution_receipt
            .liquidation_result
            .as_ref()
            .map(|liquidation| liquidation.id.to_string())
            .unwrap_or_else(|| "n/a".to_string());
        let swap_status = result
            .finalizer_result
            .swap_result
            .as_ref()
            .map(|swap| swap.status.clone())
            .unwrap_or_else(|| "none".to_string());
        let status = result.status.description();

        info!(
            event = "liquidation_outcome",
            liquidation_id = %liquidation_id,
            borrower = %result.request.liquidation.borrower.to_text(),
            debt_asset = %result.request.debt_asset.symbol(),
            collateral_asset = %result.request.collateral_asset.symbol(),
            debt_repaid = %result.formatted_debt_repaid(),
            collateral_received = %result.formatted_received_collateral(),
            collateral_payout = collateral_payout(result),
            swap_output = %result.formatted_swap_output(),
            swapper = %result.formatted_swapper(),
            swap_status = %swap_status,
            status = %status,
            expected_profit = result.expected_profit,
            realized_profit = result.profit.realized(),
            estimated_profit = result.profit.estimated(),
            profit_delta = result.profit_delta(),
            round_trip_secs = result.round_trip_secs.unwrap_or(-1),
            "Liquidation outcome"
        );
    }
}

async fn notify_liquidation_outcomes(slack_watchdog: Option<&Arc<dyn Watchdog>>, outcomes: &[LiquidationOutcome]) {
    let Some(watchdog) = slack_watchdog else {
        return;
    };

    stream::iter(outcomes)
        .for_each_concurrent(LIQUIDATION_NOTIFY_CONCURRENCY, |outcome| async move {
            watchdog.notify(liquidation_finalized_event(outcome)).await;
        })
        .await;
}

fn liquidation_finalized_event(outcome: &LiquidationOutcome) -> WatchdogEvent<'static> {
    let liquidation_id = outcome
        .execution_receipt
        .liquidation_result
        .as_ref()
        .map(|liquidation| liquidation.id.to_string())
        .unwrap_or_else(|| "n/a".to_string());

    WatchdogEvent::LiquidationFinalized {
        liquidation_id,
        borrower: outcome.request.liquidation.borrower.to_text(),
        debt_asset: outcome.request.debt_asset.symbol(),
        collateral_asset: outcome.request.collateral_asset.symbol(),
        status: outcome.formatted_status(),
        debt_repaid: outcome.formatted_debt_repaid(),
        collateral_received: outcome.formatted_received_collateral(),
        swap_output: outcome.formatted_swap_output(),
        swapper: outcome.formatted_swapper(),
        expected_profit: outcome.formatted_expected_profit(),
        profit: outcome.formatted_profit(),
        profit_delta: outcome.formatted_profit_delta(),
        round_trip_secs: outcome.formatted_round_trip_secs(),
        note: outcome.note(),
    }
}

fn print_execution_results(results: Vec<LiquidationOutcome>) {
    let mut table = Table::new();
    table.set_format(*format::consts::FORMAT_NO_LINESEP_WITH_TITLE);
    table.set_titles(Row::new(vec![
        Cell::new("Profit (Δ)"),
        Cell::new("Expected"),
        Cell::new("Debt Repaid"),
        Cell::new("Collateral"),
        Cell::new("Swap Output"),
        Cell::new("Swap Status"),
        Cell::new("Swapper"),
        Cell::new("Round Trip (s)"),
        Cell::new("Status"),
    ]));

    for result in results {
        let debt = result.formatted_debt_repaid();
        let collateral = result.formatted_received_collateral();
        let (received, swap_status) = match &result.finalizer_result.swap_result {
            Some(swap) => (result.formatted_swap_output(), swap.status.clone()),
            None => ("-".to_string(), "-".to_string()),
        };

        let delta = result.profit_delta();
        let delta_cell = {
            let text = format!(
                "{} ({})",
                result.formatted_profit(),
                result.formatted_profit_delta()
            );
            match delta.cmp(&0) {
                std::cmp::Ordering::Greater => Cell::new(&text).style_spec("Fg"),
                std::cmp::Ordering::Less => Cell::new(&text).style_spec("Fr"),
                std::cmp::Ordering::Equal => Cell::new(&text),
            }
        };

        let status_text = result.status.description();
        let status_cell = match &result.status {
            ExecutionStatus::Success => Cell::new(&status_text).style_spec("Fg"),
            _ => Cell::new(&status_text).style_spec("Fr"),
        };

        table.add_row(Row::new(vec![
            delta_cell,
            Cell::new(&result.formatted_expected_profit()),
            Cell::new(&debt),
            Cell::new(&collateral),
            Cell::new(&received),
            Cell::new(&swap_status),
            Cell::new(&result.formatted_swapper()),
            Cell::new(&result.formatted_round_trip_secs()),
            status_cell,
        ]));
    }

    table.printstd();
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, thread};

    use candid::{Nat, Principal};
    use liquidium_pipeline_core::{
        tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
        types::protocol_types::{
            AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, TransferStatus,
            TxStatus,
        },
    };

    use crate::{
        executors::executor::ExecutorRequest,
        persistance::{LiquidationIntentStatus, LiquidationIntentStore, ResultStatus, WalStore},
        stages::executor::{ExecutionReceipt, ExecutionStatus},
        swappers::model::SwapRequest,
    };

    use super::{SqliteWalStore, build_execution_runtime, liquidation_finalized_event, spawn_runtime_thread};
    use crate::finalizers::{
        finalizer::{FinalizerResult, UnswappedCollateral},
        liquidation_outcome::LiquidationOutcome,
    };
    use crate::watchdog::WatchdogEvent;

    fn request(with_swap: bool) -> ExecutorRequest {
        let token = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ICP".to_string(),
            decimals: 8,
            fee: Nat::from(10_000u64),
        };
        ExecutorRequest {
            funding: Default::default(),
            liquidation: LiquidationRequest {
                borrower: Principal::anonymous(),
                debt_pool_id: Principal::anonymous(),
                collateral_pool_id: Principal::anonymous(),
                debt_amount: Nat::from(100_000u64),
                receiver_address: Principal::anonymous(),
                buy_bad_debt: false,
                collateral_share_receiver: None,
            },
            swap_args: with_swap.then(|| SwapRequest {
                pay_asset: token.asset_id(),
                pay_amount: ChainTokenAmount::from_raw(token.clone(), Nat::from(100_000u64)),
                receive_asset: token.asset_id(),
                receive_address: None,
                max_slippage_bps: None,
                venue_hint: None,
            }),
            debt_asset: token.clone(),
            collateral_asset: token,
            expected_profit: 1,
            ref_price: Nat::from(1u8),
            debt_ref_price: Nat::from(1u8),
            ref_price_at: 1,
            debt_approval_needed: false,
            min_collateral_amount: Nat::from(90_000u64),
        }
    }

    fn receipt(id: u128, collateral_status: TransferStatus, with_swap: bool) -> ExecutionReceipt {
        let status = if matches!(collateral_status, TransferStatus::Success) {
            ExecutionStatus::Success
        } else {
            ExecutionStatus::CollateralTransferFailed("waiting".to_string())
        };
        ExecutionReceipt {
            request: request(with_swap),
            liquidation_result: Some(LiquidationResult {
                supply_funding: None,
                amounts: LiquidationAmounts {
                    collateral_received: Nat::from(100_000u64),
                    debt_repaid: Nat::from(90_000u64),
                    collateral_received_as_shares_native: None,
                },
                collateral_asset: AssetType::Unknown,
                debt_asset: AssetType::Unknown,
                status: LiquidationStatus::Success,
                timestamp: 1,
                change_tx: TxStatus {
                    tx_id: None,
                    status: TransferStatus::Success,
                },
                collateral_tx: TxStatus {
                    tx_id: None,
                    status: collateral_status,
                },
                id,
                collateral_share_receiver: None,
            }),
            status,
            change_received: true,
        }
    }

    /// A finished outcome of liquidation 7 with this finalizer result and status.
    fn outcome(result: FinalizerResult, status: ExecutionStatus) -> LiquidationOutcome {
        let receipt = receipt(7, TransferStatus::Success, true);
        LiquidationOutcome {
            request: receipt.request.clone(),
            execution_receipt: receipt,
            finalizer_result: result,
            status,
            expected_profit: 0,
            profit: crate::finalizers::liquidation_outcome::Profit::Realized(0),
            round_trip_secs: Some(60),
        }
    }

    /// A finished row whose collateral no venue could swap, with the reason the finalizer gave.
    fn unswapped(collateral: UnswappedCollateral, reason: &str) -> FinalizerResult {
        FinalizerResult {
            unswapped: Some(collateral),
            ..FinalizerResult::finished_without_swap(Some("recovery".to_string()), Some(reason.to_string()))
        }
    }

    /// The status and note of the Slack message for an outcome.
    fn status_and_note(outcome: &LiquidationOutcome) -> (String, Option<String>) {
        match liquidation_finalized_event(outcome) {
            WatchdogEvent::LiquidationFinalized { status, note, .. } => (status, note),
            other => panic!("unexpected event {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_stage_retries_while_another_stage_keeps_running() {
        let interval = super::EXECUTION_WORKER_POLL_INTERVAL;
        let budget = interval * 3;
        let (attempt, mut attempts) = tokio::sync::mpsc::unbounded_channel();
        let (tick, mut ticks) = tokio::sync::mpsc::unbounded_channel();
        let slow = tokio::spawn(super::poll_stage("slow", budget, move || {
            attempt.send(()).unwrap();
            std::future::pending::<Result<(), String>>()
        }));
        let healthy = tokio::spawn(super::poll_stage("healthy", budget, move || {
            tick.send(()).unwrap();
            std::future::ready(Ok::<_, String>(()))
        }));

        attempts.recv().await.unwrap();
        tokio::time::timeout(budget, async {
            ticks.recv().await.unwrap();
            ticks.recv().await.unwrap();
        })
        .await
        .unwrap();
        assert!(attempts.try_recv().is_err());
        tokio::time::timeout(budget + interval, attempts.recv())
            .await
            .unwrap()
            .unwrap();
        slow.abort();
        healthy.abort();
    }

    #[test]
    fn execution_runtime_runs_on_the_named_os_thread() {
        let runtime = build_execution_runtime().expect("execution runtime");
        let (sender, receiver) = mpsc::channel();
        let worker = spawn_runtime_thread(runtime, async move {
            tokio::task::yield_now().await;
            sender
                .send(thread::current().name().map(str::to_owned))
                .expect("send thread name");
        })
        .expect("spawn execution thread");

        assert_eq!(
            receiver.recv().expect("receive thread name").as_deref(),
            Some("liquidation-execution")
        );
        worker.join().expect("execution thread should exit cleanly");
    }

    #[tokio::test]
    async fn acceptance_makes_work_visible_to_the_execution_reader() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let wal_path = temp.path().join("wal.db");
        let intake_writer = SqliteWalStore::new(wal_path.to_str().unwrap()).expect("writer");

        for (intent_id, liquidation_id, receipt) in [
            ("swap-ready", "1", receipt(1, TransferStatus::Success, true)),
            ("waiting", "2", receipt(2, TransferStatus::Pending, true)),
            ("no-swap", "3", receipt(3, TransferStatus::Success, false)),
        ] {
            intake_writer
                .create_submitting(intent_id, &receipt.request)
                .await
                .expect("create intent");
            intake_writer
                .mark_accepted(intent_id, liquidation_id, &receipt)
                .await
                .expect("accept intent");
        }

        drop(intake_writer);
        let wal = SqliteWalStore::new_read_only_with_busy_timeout(wal_path.to_str().unwrap(), 5_000).expect("reader");
        assert_eq!(
            wal.get_result("1").await.unwrap().unwrap().status,
            ResultStatus::Enqueued
        );
        assert_eq!(
            wal.get_result("2").await.unwrap().unwrap().status,
            ResultStatus::WaitingCollateral
        );
        // No swap, but the finalize stage still records the outcome (audit L03).
        assert_eq!(
            wal.get_result("3").await.unwrap().unwrap().status,
            ResultStatus::Enqueued
        );
    }

    #[tokio::test]
    async fn mismatched_receipt_leaves_the_intent_unaccepted() {
        let temp = tempfile::NamedTempFile::new().expect("temporary database");
        let store = SqliteWalStore::new(temp.path().to_str().unwrap()).expect("store");
        let receipt = receipt(9, TransferStatus::Success, true);
        store.create_submitting("bad", &receipt.request).await.unwrap();
        assert!(store.mark_accepted("bad", "10", &receipt).await.is_err());
        assert_eq!(store.get_intent("bad").await.unwrap().unwrap().status, LiquidationIntentStatus::Submitting);
        assert!(store.get_result("10").await.unwrap().is_none());
    }

    #[test]
    fn collateral_moved_to_recovery_reports_recovered_with_its_reason() {
        let reason = "No venue can swap the collateral, so it went to the recovery account (tx 17).";
        let recovered = outcome(
            unswapped(UnswappedCollateral::Recovered, reason),
            ExecutionStatus::Success,
        );

        assert_eq!(
            status_and_note(&recovered),
            ("Recovered".to_string(), Some(reason.to_string()))
        );
    }

    /// Nothing moved, so the status must not send the operator to the recovery account.
    #[test]
    fn collateral_below_its_transfer_fee_reports_kept_with_its_reason() {
        let reason = "No venue can swap the collateral, and 0.0001 ICP is below its transfer fee, so it stays in the trader account.";
        let kept = outcome(unswapped(UnswappedCollateral::Kept, reason), ExecutionStatus::Success);

        assert_eq!(status_and_note(&kept), ("Kept".to_string(), Some(reason.to_string())));
    }

    #[test]
    fn a_swap_without_a_reason_reports_success_and_no_note() {
        let swapped = outcome(
            FinalizerResult::finished_without_swap(Some("multi_venue".to_string()), None),
            ExecutionStatus::Success,
        );

        assert_eq!(status_and_note(&swapped), ("Success".to_string(), None));
    }

    /// A failed row has its reason in the status already, so the note would only repeat it.
    #[test]
    fn a_failed_row_has_no_note() {
        let failed = outcome(
            FinalizerResult::finished_without_swap(None, Some("no route".to_string())),
            ExecutionStatus::SwapFailed("finalizer permanent failure: no route".to_string()),
        );

        assert_eq!(
            status_and_note(&failed),
            ("SwapFailed: finalizer permanent failure: no route".to_string(), None)
        );
    }
}
