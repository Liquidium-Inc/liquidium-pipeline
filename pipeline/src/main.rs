mod accounting;
mod commands;
mod config;
mod constants;
mod context;
mod executors;
mod finalizers;
mod bridge;
mod liquidation;
mod operator;
mod outbound;
mod output;
mod persistance;
mod price_oracle;
mod simulator;
mod stage;
mod stages;
pub mod swappers;
mod wal;

mod approval_state;
mod control_plane;
mod tui;
mod utils;
mod watchdog;
use clap::{Parser, Subcommand};
use liquidium_pipeline_commons::env::load_env;
use liquidium_pipeline_commons::telemetry::{init_telemetry_from_env, init_telemetry_from_env_with_log_file};
use std::io::Write as _;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::process::Command;
use std::process::ExitCode;
#[cfg(target_os = "linux")]
use std::time::{Duration, SystemTime};

use crate::commands::liquidation_loop::run_liquidation_loop;
use crate::control_plane::run_supply_command;
use crate::liquidation::supply_service::SupplyCommand;
use crate::outbound::driver::OperatorDecision;
use crate::operator::{ReconcileAction, ReconcileRequest};

#[derive(Parser)]
#[command(name = "liquidator")]
#[command(about = "Liquidator Bot CLI to run liquidations, check balances, withdraw funds, and manage accounts.")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    // Starts the liquidation daemon loop
    Run {
        // Control socket path.
        #[arg(long)]
        sock_path: Option<PathBuf>,
        // Optional local log file.
        // `--log-file` (without a value) uses the default temp path.
        // `--log-file /path/to/file.log` uses the provided path.
        #[arg(long, num_args = 0..=1, value_name = "PATH", conflicts_with = "no_log_file")]
        log_file: Option<Option<PathBuf>>,
        // Disable local file logs explicitly.
        #[arg(long, conflicts_with = "log_file")]
        no_log_file: bool,
    },

    // Starts the interactive attachable TUI client.
    Tui {
        // Control socket path.
        #[arg(long)]
        sock_path: Option<PathBuf>,
        // Linux systemd unit for journalctl log source.
        #[arg(long, default_value = "liquidator.service")]
        unit_name: String,
        // Optional log file for TUI file-tail mode. If omitted and the default
        // log file exists, TUI tails it automatically.
        #[arg(long)]
        log_file: Option<PathBuf>,
    },

    // Shows wallet token balances
    Balance,

    /// Quotes one liquidation using read-only canister calls and the local reservation journal.
    LiquidationDryRun {
        #[arg(long)]
        borrower: candid::Principal,
        #[arg(long)]
        debt_pool: candid::Principal,
        #[arg(long)]
        collateral_pool: candid::Principal,
        #[arg(long)]
        repayment_native: candid::Nat,
        /// Uses this principal for eligibility and wallet-balance checks.
        #[arg(long)]
        caller: Option<candid::Principal>,
    },

    // Withdraws funds. Without flags, starts the interactive wizard.
    // With flags, performs a non-interactive withdrawal.
    Withdraw {
        /// Source account: "main", "trader", "recovery", or "bridge" (non-interactive)
        #[arg(long)]
        source: Option<String>,
        /// Destination:
        /// - ICP assets: "main", "trader", "recovery", "bridge", or full Account string
        /// - native ICP: also a 64-hex ledger account id (exchange deposit addresses)
        /// - EVM assets: "main", "bridge", or 0x... address
        #[arg(long)]
        destination: Option<String>,
        // Asset symbol (e.g., "ckUSDT") or "all" (non-interactive)
        #[arg(long)]
        asset: Option<String>,
        // Amount as decimal (respects token decimals) or "all" (non-interactive)
        #[arg(long)]
        amount: Option<String>,
    },

    // Temporary command for backend-first SOL <-> ckSOL bridge testing.
    BridgeSolSubmit {
        /// Direction: sol-to-cksol or cksol-to-sol
        #[arg(long)]
        direction: String,
        /// Amount in SOL/ckSOL human units
        #[arg(long)]
        amount: f64,
        /// Optional source override
        #[arg(long)]
        source: Option<String>,
        /// Optional destination override
        #[arg(long)]
        destination: Option<String>,
        /// If set, fetches an immediate status snapshot for the returned bridge id
        #[arg(long)]
        check_status: bool,
        /// Skip auto-prefund step for sol-to-cksol.
        #[arg(long, default_value_t = false)]
        skip_prefund: bool,
        /// Additional lamports to prefund above bridge amount before sol-to-cksol submit.
        #[arg(long, default_value_t = 2_000_000u64)]
        prefund_buffer_lamports: u64,
        /// Optional proxy canister principal used for proxy-forwarded process_deposit cycles payment.
        #[arg(long)]
        proxy_canister: Option<String>,
    },

    // Temporary command to query status for a bridge id from BridgeSolSubmit.
    BridgeSolStatus {
        /// Bridge id returned by BridgeSolSubmit
        #[arg(long)]
        bridge_id: String,
    },

    // Temporary command to print recent Solana txs for a ckSOL deposit bridge id.
    BridgeSolDepositTx {
        /// ckSOL deposit bridge id returned by BridgeSolSubmit (sol-to-cksol)
        #[arg(long)]
        bridge_id: String,
        /// Max number of recent signatures to print (1..100)
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },

    // Manual retry for stuck SOL->ckSOL deposit processing via process_deposit.
    BridgeSolProcessDeposit {
        /// Solana transaction signature to process.
        #[arg(long)]
        signature: String,
        /// Optional ckSOL deposit bridge id; when provided owner/subaccount are derived from it.
        #[arg(long)]
        bridge_id: Option<String>,
        /// Optional explicit owner principal override.
        #[arg(long)]
        owner: Option<String>,
        /// Optional subaccount override as 64-char hex, or "none".
        #[arg(long)]
        subaccount: Option<String>,
        /// Optional proxy canister principal override.
        #[arg(long)]
        proxy_canister: Option<String>,
    },

    // Places two small IOC limit sells on MEXC: one above the market, which
    // must not fill, and one at the best bid. Without --confirm it sends nothing.
    MexcOrderCheck {
        /// Market as the pipeline names it (e.g. "ICP_USDT")
        #[arg(long)]
        market: String,
        /// Base quantity of each order, above the MEXC minimum order value
        #[arg(long)]
        quantity: f64,
        /// Price decimals of the market (MEXC "quotePrecision")
        #[arg(long)]
        price_decimals: u32,
        /// Place the orders. Without it the command only prints the plan.
        #[arg(long)]
        confirm: bool,
    },

    // Sends one small MEXC withdrawal with an order id, then checks that the
    // withdraw history returns that id. Without --confirm it sends nothing.
    MexcWithdrawCheck {
        /// Asset as the pipeline plans it (e.g. "SOL")
        #[arg(long)]
        asset: String,
        /// Network as the pipeline plans it (e.g. "SOL")
        #[arg(long)]
        network: String,
        /// Destination address. Use an address we control.
        #[arg(long)]
        address: String,
        /// Amount in asset units, above the MEXC minimum for the network
        #[arg(long)]
        amount: f64,
        /// Send the withdrawal. Without it the command only reads the history.
        #[arg(long)]
        confirm: bool,
    },

    // Shows a parked liquidation row, or answers its open question and
    // releases the parked leg. It talks to the running daemon.
    Reconcile {
        /// Liquidation row id
        liq_id: String,
        /// Leg id, needed when more than one leg of the row is parked
        #[arg(long)]
        leg: Option<String>,
        /// The undecided action happened: give its receipt or provider id
        #[arg(long, conflicts_with_all = ["absent", "release"])]
        landed: Option<String>,
        /// Closes an unresolved share payout without crediting its proceeds.
        #[arg(long, conflicts_with_all = ["landed", "release", "absent", "leg"])]
        close_payout: Option<String>,
        /// The undecided action did not happen: the leg checks once more, then acts again
        #[arg(long, conflicts_with = "release")]
        absent: bool,
        /// Release a parked leg that has no open question
        #[arg(long)]
        release: bool,
        /// Control socket path of the running daemon
        #[arg(long)]
        sock_path: Option<PathBuf>,
    },

    /// Shows or reconciles a manual supply operation.
    SupplyReconcile {
        /// Supply operation UUID from the TUI or daemon logs.
        id: String,
        #[arg(long)]
        sock_path: Option<PathBuf>,
        #[command(subcommand)]
        action: Option<SupplyReconcileAction>,
    },

    /// Closes a failed supply payout only after verifying that retries ended and no payment landed.
    SupplyCollateralAbsent {
        id: u128,
        #[arg(long)]
        db_path: PathBuf,
        /// Identifies the terminal Lending outflow with no remaining retries.
        #[arg(long)]
        lending_evidence: String,
        /// Identifies the ledger history checked for the missing payout.
        #[arg(long)]
        ledger_evidence: String,
    },

    /// Records an operator's verified absence of a wallet liquidation while the daemon is stopped.
    WalletIntentAbsent {
        id: String,
        #[arg(long)]
        db_path: PathBuf,
        /// Identifies the complete Lending history checked for this borrower and debt pool.
        #[arg(long)]
        lending_evidence: String,
        /// Identifies the synced Main ledger history checked for the missing offer debit.
        #[arg(long)]
        ledger_evidence: String,
    },

    /// Records verified share-payout scope for an unreadable historical liquidation.
    SupplyHoldingReconcile {
        id: u128,
        /// Existing execution journal containing the liquidation.
        #[arg(long)]
        db_path: PathBuf,
        /// Reference to the evidence used to verify the payout.
        #[arg(long)]
        evidence: String,
        #[command(subcommand)]
        action: SupplyHoldingAction,
    },

    /// Verifies an incoming Main transfer with the memo liquidium-topup.
    MainTopup {
        ledger: candid::Principal,
        block: u64,
    },

    /// Reconciles a saved Main wallet withdrawal against ledger evidence.
    MainWithdrawalReconcile {
        id: String,
        #[command(subcommand)]
        action: MainWithdrawalAction,
    },

    /// Reconciles an expired supply-funded liquidation ingress.
    SupplyIntentReconcile {
        id: String,
        #[command(subcommand)]
        action: SupplyIntentAction,
    },

    // Account management commands
    Account {
        #[command(subcommand)]
        subcommand: AccountCommands,
    },
}

#[derive(Subcommand)]
enum SupplyReconcileAction {
    /// Closes an accepted payout under review without booking proceeds.
    ClosePayout { reason: String },
    /// Rechecks the saved operation without sending a new withdrawal.
    Recheck,
    /// Records a verified funding block, Lending outflow ID, or payout block.
    Landed { receipt: String },
    /// Records that the expired funding transfer or withdrawal did not happen.
    Absent,
    /// Records the refund receipt for a deposit awaiting credit.
    Refunded { receipt: String },
}

#[derive(Subcommand)]
enum SupplyHoldingAction {
    /// Records a share payout to this pool and profile.
    Shares {
        pool: candid::Principal,
        profile: candid::Principal,
    },
    /// Records a liquidation that credited no supply shares.
    NoShares,
}

#[derive(Subcommand)]
enum MainWithdrawalAction {
    /// Records the ledger block matching the saved transfer.
    Landed { block: u64 },
    /// Records verified absence after the ledger transfer expires.
    Absent {
        #[arg(long)]
        evidence: String,
    },
}

#[derive(Subcommand)]
enum SupplyIntentAction {
    /// Records the Lending event matching the saved ingress.
    Landed { event: u128 },
    /// Records verified absence after the signed ingress expires.
    Absent {
        #[arg(long)]
        evidence: String,
    },
}

#[derive(Subcommand)]
enum AccountCommands {
    // Shows the wallet principal
    Show,

    // Generates a new identity or account key (implementation specific)
    New,
}

fn report_operator_resolution(result: anyhow::Result<()>, id: &str) -> ExitCode {
    match result {
        Ok(()) => {
            println!("Reconciled {id}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("Reconciliation failed for {id}: {error:#}");
            ExitCode::FAILURE
        }
    }
}

/// Process entrypoint.
///
/// Returns [`ExitCode`] rather than exiting in place so the telemetry guard is
/// still dropped (and buffered logs flushed) on the way out. Fatal faults must
/// report a non-zero status: a supervisor that distinguishes clean shutdown from
/// failure would otherwise read a permanently broken daemon as having stopped
/// successfully.
#[tokio::main]
async fn main() -> ExitCode {
    // The workbench supplies the whole simulator environment. dotenv also reads
    // parent directories, so host settings could otherwise leak in.
    if !simulator::ENABLED {
        load_env();
    }
    let cli = Cli::parse();
    let running_under_systemd = is_systemd_service_process();

    if matches!(cli.command, Commands::Run { .. })
        && let Some(reason) = detect_manual_run_block_reason(running_under_systemd)
    {
        eprintln!("{reason}");
        return ExitCode::FAILURE;
    }

    // Telemetry writes to stdout by default; in TUI mode it will corrupt the terminal.
    // The TUI sets up its own in-app log sink instead.
    let _telemetry_guard = match &cli.command {
        Commands::Tui { .. } | Commands::LiquidationDryRun { .. } => None,
        Commands::Run {
            log_file, no_log_file, ..
        } => {
            let mut telemetry_log_file = effective_run_log_file(log_file.clone(), *no_log_file);
            if let Some(path) = telemetry_log_file.as_deref()
                && let Err(err) = ensure_log_file_parent_exists(path)
            {
                eprintln!(
                    "Warning: cannot create log-file parent for {}: {err}. Falling back to stdout logs.",
                    path.display()
                );
                telemetry_log_file = None;
            }

            match init_telemetry_from_env_with_log_file(telemetry_log_file.as_deref()) {
                Ok(guard) => Some(guard),
                Err(err) => {
                    if let Some(path) = telemetry_log_file.as_deref() {
                        eprintln!(
                            "Failed to initialize telemetry with log file {}: {err}. Falling back to stdout logs.",
                            path.display()
                        );
                        match init_telemetry_from_env_with_log_file(None) {
                            Ok(guard) => Some(guard),
                            Err(stdout_err) => {
                                eprintln!("Failed to initialize telemetry fallback: {stdout_err}");
                                return ExitCode::FAILURE;
                            }
                        }
                    } else {
                        eprintln!("Failed to initialize telemetry: {err}");
                        return ExitCode::FAILURE;
                    }
                }
            }
        }
        _ => match init_telemetry_from_env() {
            Ok(guard) => Some(guard),
            Err(err) => {
                eprintln!("Failed to initialize telemetry: {err}");
                return ExitCode::FAILURE;
            }
        },
    };

    match cli.command {
        Commands::LiquidationDryRun {
            borrower,
            debt_pool,
            collateral_pool,
            repayment_native,
            caller,
        } => {
            match commands::liquidation_dry_run::run(borrower, debt_pool, collateral_pool, repayment_native, caller)
                .await
            {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    eprintln!("Liquidation dry run: {error:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Run { sock_path, .. } => {
            let sock_path = sock_path.unwrap_or_else(control_plane::default_sock_path);
            run_liquidation_loop(sock_path).await
        }
        Commands::Tui {
            sock_path,
            unit_name,
            log_file,
        } => {
            let inferred_log_file = infer_tui_log_file(log_file, &unit_name);
            let opts = commands::tui::TuiOptions {
                sock_path,
                unit_name,
                log_file: inferred_log_file,
            };
            let code = match commands::tui::run(opts).await {
                Ok(()) => 0,
                Err(err) => {
                    // Best effort: `eprintln!` panics when the terminal is gone, which would skip the exit below.
                    let _ = writeln!(std::io::stderr(), "TUI exited with error: {err}");
                    1
                }
            };
            // Exits now instead of waiting for the keyboard thread, which can be stuck on a dead terminal.
            // The TUI starts no telemetry, so nothing is left to flush.
            std::process::exit(code)
        }
        Commands::Balance => {
            if let Err(e) = commands::funds::funds().await {
                eprintln!("Balance check failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::Withdraw {
            source,
            destination,
            asset,
            amount,
        } => {
            let has_any = source.is_some() || destination.is_some() || asset.is_some() || amount.is_some();
            if has_any {
                // Validate that all required args are present
                match (
                    source.as_deref(),
                    destination.as_deref(),
                    asset.as_deref(),
                    amount.as_deref(),
                ) {
                    (Some(s), Some(d), Some(a), Some(am)) => {
                        if let Err(e) = commands::withdraw::withdraw_noninteractive(s, d, a, am).await {
                            eprintln!("Withdraw failed: {:#}", e);
                            return ExitCode::FAILURE;
                        }
                        ExitCode::SUCCESS
                    }
                    _ => {
                        eprintln!(
                            "Missing flags. Required for non-interactive: --source <main|trader|recovery|bridge> --destination <main|trader|recovery|bridge|ACCOUNT|0xEVM_ADDRESS> --asset <SYMBOL|all> --amount <DECIMAL|all>.\nRun without flags to use the interactive wizard."
                        );
                        ExitCode::FAILURE
                    }
                }
            } else {
                // Interactive wizard
                if let Err(e) = commands::withdraw::withdraw().await {
                    eprintln!("Withdraw failed: {:#}", e);
                    return ExitCode::FAILURE;
                }
                ExitCode::SUCCESS
            }
        }
        Commands::BridgeSolSubmit {
            direction,
            amount,
            source,
            destination,
            check_status,
            skip_prefund,
            prefund_buffer_lamports,
            proxy_canister,
        } => {
            if let Err(e) = commands::bridge_sol::submit(
                &direction,
                amount,
                source.as_deref(),
                destination.as_deref(),
                check_status,
                skip_prefund,
                prefund_buffer_lamports,
                proxy_canister.as_deref(),
            )
            .await
            {
                eprintln!("Bridge SOL submit failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::BridgeSolStatus { bridge_id } => {
            if let Err(e) = commands::bridge_sol::status(&bridge_id).await {
                eprintln!("Bridge SOL status failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::BridgeSolDepositTx { bridge_id, limit } => {
            if let Err(e) = commands::bridge_sol::print_deposit_txs(&bridge_id, limit).await {
                eprintln!("Bridge SOL deposit tx lookup failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::BridgeSolProcessDeposit {
            signature,
            bridge_id,
            owner,
            subaccount,
            proxy_canister,
        } => {
            if let Err(e) = commands::bridge_sol::process_deposit(
                &signature,
                bridge_id.as_deref(),
                owner.as_deref(),
                subaccount.as_deref(),
                proxy_canister.as_deref(),
            )
            .await
            {
                eprintln!("Bridge SOL process_deposit failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::MexcOrderCheck {
            market,
            quantity,
            price_decimals,
            confirm,
        } => {
            if let Err(e) = commands::mexc_order_check::check(&market, quantity, price_decimals, confirm).await {
                eprintln!("MEXC order check failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::MexcWithdrawCheck {
            asset,
            network,
            address,
            amount,
            confirm,
        } => {
            if let Err(e) = commands::mexc_withdraw_check::check(&asset, &network, &address, amount, confirm).await {
                eprintln!("MEXC withdraw check failed: {}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
        Commands::Reconcile {
            liq_id,
            leg,
            landed,
            close_payout,
            absent,
            release,
            sock_path,
        } => {
            let action = match (landed, absent, release) {
                _ if close_payout.is_some() => ReconcileAction::ClosePayout(close_payout.unwrap()),
                (Some(receipt), _, _) => ReconcileAction::Answer(OperatorDecision::Landed { receipt }),
                (None, true, _) => ReconcileAction::Answer(OperatorDecision::Absent),
                (None, false, true) => ReconcileAction::Release,
                (None, false, false) => ReconcileAction::Show,
            };
            let request = ReconcileRequest {
                liq_id,
                leg_id: leg,
                action,
            };
            let sock_path = sock_path.unwrap_or_else(control_plane::default_sock_path);
            match control_plane::send_reconcile(&sock_path, &request).await {
                Ok(report) => {
                    println!("{report}");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("Reconcile failed: {}", e);
                    ExitCode::FAILURE
                }
            }
        }
        Commands::SupplyCollateralAbsent {
            id,
            db_path,
            lending_evidence,
            ledger_evidence,
        } => {
            let result: anyhow::Result<()> = async {
                anyhow::ensure!(db_path.is_file(), "execution journal does not exist");
                let Some(_lease) = control_plane::try_acquire_db_lock(&db_path)? else {
                    anyhow::bail!("stop the daemon before closing a collateral payout");
                };
                let path = db_path
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("invalid journal path"))?;
                let db = persistance::sqlite::SqliteWalStore::new(path)?;
                stages::settlement_watcher::record_collateral_absence(&db, id, &lending_evidence, &ledger_evidence)
                    .await
            }
            .await;
            match result {
                Ok(()) => {
                    println!("Recorded terminal collateral failure for liquidation {id}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("Collateral reconciliation failed: {error:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::WalletIntentAbsent {
            id,
            db_path,
            lending_evidence,
            ledger_evidence,
        } => {
            let result: anyhow::Result<()> = (|| {
                anyhow::ensure!(db_path.is_file(), "execution journal does not exist");
                let Some(_lease) = control_plane::try_acquire_db_lock(&db_path)? else {
                    anyhow::bail!("stop the daemon before reconciling a wallet intent");
                };
                let path = db_path.to_str().ok_or_else(|| anyhow::anyhow!("invalid journal path"))?;
                persistance::sqlite::SqliteWalStore::new(path)?.record_wallet_absence(
                    &id,
                    &lending_evidence,
                    &ledger_evidence,
                )
            })();
            match result {
                Ok(()) => {
                    println!("Recorded verified absence of wallet intent {id}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("Wallet intent reconciliation failed: {error:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::SupplyHoldingReconcile {
            id,
            db_path,
            evidence,
            action,
        } => {
            use persistance::{sqlite::SqliteWalStore, supply_records::HoldingScope};

            let scope = match action {
                SupplyHoldingAction::Shares { pool, profile } => HoldingScope::Shares { pool, profile },
                SupplyHoldingAction::NoShares => HoldingScope::NoShares,
            };
            let result = (|| {
                anyhow::ensure!(db_path.is_file(), "execution journal does not exist");
                let path = db_path
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("invalid journal path"))?;
                SqliteWalStore::new(path)?.reconcile_holding_scope(&id.to_string(), scope, &evidence)
            })();
            match result {
                Ok(()) => {
                    println!("Reconciled holding scope for liquidation {id}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("Holding scope reconciliation failed: {error:#}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::MainTopup { ledger, block } => {
            let result = async {
                let ctx = context::init_context_best_effort().await.map_err(anyhow::Error::msg)?;
                outbound::main_wallet::confirm_topup(&ctx, ledger, block).await
            }
            .await;
            report_operator_resolution(result, &block.to_string())
        }
        Commands::MainWithdrawalReconcile { id, action } => {
            use persistance::main_transfers::MainWithdrawalResolution;

            let resolution = match action {
                MainWithdrawalAction::Landed { block } => MainWithdrawalResolution::Landed { block },
                MainWithdrawalAction::Absent { evidence } => MainWithdrawalResolution::Absent { evidence },
            };
            let result = async {
                let ctx = context::init_context_best_effort().await.map_err(anyhow::Error::msg)?;
                outbound::main_wallet::reconcile(&ctx, &id, resolution).await
            }
            .await;
            report_operator_resolution(result, &id)
        }
        Commands::SupplyIntentReconcile { id, action } => {
            use liquidation::intent_recovery::{IntentRecovery, SupplyIntentDecision};
            use liquidium_pipeline_connectors::backend::ledger_history_backend::IndexLedgerHistory;
            use std::sync::Arc;

            let decision = match action {
                SupplyIntentAction::Landed { event } => SupplyIntentDecision::Landed { event },
                SupplyIntentAction::Absent { evidence } => SupplyIntentDecision::Absent { evidence },
            };
            let result = async {
                let ctx = context::init_context_best_effort().await.map_err(anyhow::Error::msg)?;
                let wal = Arc::new(persistance::sqlite::SqliteWalStore::new(&ctx.config.db_path)?);
                let history = Arc::new(IndexLedgerHistory::new(ctx.agent.clone()));
                IntentRecovery::new(
                    ctx.agent.clone(),
                    wal,
                    history,
                    ctx.config.lending_canister,
                    ctx.config.liquidator_principal,
                )
                .reconcile_supply_intent(&id, decision)
                .await
            }
            .await;
            report_operator_resolution(result, &id)
        }
        Commands::SupplyReconcile { id, sock_path, action } => {
            let command = match action {
                None => SupplyCommand::Status { id },
                Some(SupplyReconcileAction::ClosePayout { reason }) => SupplyCommand::ClosePayout { id, reason },
                Some(SupplyReconcileAction::Recheck) => SupplyCommand::Recheck { id },
                Some(SupplyReconcileAction::Landed { receipt }) => SupplyCommand::Resolve {
                    id,
                    decision: OperatorDecision::Landed { receipt },
                },
                Some(SupplyReconcileAction::Absent) => SupplyCommand::Resolve {
                    id,
                    decision: OperatorDecision::Absent,
                },
                Some(SupplyReconcileAction::Refunded { receipt }) => SupplyCommand::Refunded { id, receipt },
            };
            let backend = sock_path.as_ref().map(|_| control_plane::SupplyBackend::Daemon);
            let socket = sock_path.unwrap_or_else(control_plane::default_sock_path);
            let report = async {
                let operation = run_supply_command(&socket, backend, command, async {
                    context::init_context_best_effort().await.map(std::sync::Arc::new)
                })
                .await
                .map_err(|error| error.to_string())?;
                serde_json::to_string_pretty(&operation)
                    .map_err(|error| format!("could not format the saved supply operation: {error}"))
            }
            .await;
            match report {
                Ok(report) => {
                    println!("{report}");
                    ExitCode::SUCCESS
                }
                Err(error) => {
                    eprintln!("Supply reconciliation failed: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Account { subcommand } => {
            let outcome = match subcommand {
                AccountCommands::Show => commands::account::show().await,
                AccountCommands::New => commands::account::new().await,
            };
            if let Err(e) = outcome {
                eprintln!("Account command failed: {:#}", e);
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
    }
}

fn is_systemd_service_process() -> bool {
    #[cfg(target_os = "linux")]
    {
        std::env::var_os("INVOCATION_ID").is_some() || std::env::var_os("JOURNAL_STREAM").is_some()
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

fn effective_run_log_file(requested: Option<Option<PathBuf>>, no_log_file: bool) -> Option<PathBuf> {
    if no_log_file {
        return None;
    }

    match requested {
        Some(Some(path)) => Some(path),
        Some(None) => Some(control_plane::default_log_file_path()),
        None => None,
    }
}

#[cfg(target_os = "linux")]
fn infer_tui_log_file(requested: Option<PathBuf>, unit_name: &str) -> Option<PathBuf> {
    if requested.is_some() {
        return requested;
    }

    match is_systemd_unit_active(unit_name) {
        Ok(true) => None,
        Ok(false) => {
            let candidate = control_plane::default_log_file_path();
            if should_infer_tui_log_file(&candidate) {
                Some(candidate)
            } else {
                None
            }
        }
        Err(err) => {
            eprintln!("Warning: unable to query systemd unit state for '{unit_name}': {err}. Defaulting to journald.");
            None
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn infer_tui_log_file(requested: Option<PathBuf>, unit_name: &str) -> Option<PathBuf> {
    if requested.is_some() {
        return requested;
    }
    let _ = unit_name;
    let candidate = control_plane::default_log_file_path();
    if candidate.is_file() { Some(candidate) } else { None }
}

#[cfg(target_os = "linux")]
fn should_infer_tui_log_file(path: &std::path::Path) -> bool {
    const MAX_FILE_AGE: Duration = Duration::from_secs(15 * 60);

    if !path.is_file() {
        return false;
    }

    let modified = match std::fs::metadata(path).and_then(|meta| meta.modified()) {
        Ok(modified) => modified,
        Err(_) => return false,
    };

    match SystemTime::now().duration_since(modified) {
        Ok(age) => age <= MAX_FILE_AGE,
        // Clock skew or future timestamp: treat as active file.
        Err(_) => true,
    }
}

fn ensure_log_file_parent_exists(path: &std::path::Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn detect_manual_run_block_reason(running_under_systemd: bool) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        if running_under_systemd {
            return None;
        }

        if !std::path::Path::new("/run/systemd/system").exists() {
            return None;
        }

        let unit_name = std::env::var("LIQUIDATOR_SYSTEMD_UNIT").unwrap_or_else(|_| "liquidator.service".to_string());
        match is_systemd_unit_active(&unit_name) {
            Ok(true) => Some(format!(
                "Refusing to start duplicate daemon: systemd unit '{unit_name}' is already active.\nUse `liquidator tui` to attach, or stop the unit first: sudo systemctl stop {unit_name}"
            )),
            Ok(false) => None,
            Err(err) => {
                eprintln!("Warning: unable to query systemd unit state for '{unit_name}': {err}");
                None
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = running_under_systemd;
        None
    }
}

#[cfg(target_os = "linux")]
fn is_systemd_unit_active(unit_name: &str) -> std::io::Result<bool> {
    let status = Command::new("systemctl")
        .args(["is-active", "--quiet", unit_name])
        .status()?;
    Ok(status.success())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use std::fs::File;
    #[cfg(target_os = "linux")]
    use tempfile::TempDir;

    #[test]
    fn run_log_file_resolution_no_flags_disables_file_sink() {
        let resolved = effective_run_log_file(None, false);
        assert_eq!(resolved, None);
    }

    #[test]
    fn run_log_file_resolution_no_log_file_disables_file_sink() {
        let resolved = effective_run_log_file(Some(None), true);
        assert_eq!(resolved, None);
    }

    #[test]
    fn run_log_file_resolution_flag_without_value_uses_default() {
        let resolved = effective_run_log_file(Some(None), false);
        assert_eq!(resolved, Some(control_plane::default_log_file_path()));
    }

    #[test]
    fn run_log_file_resolution_custom_path() {
        let custom = PathBuf::from("/tmp/custom.log");
        let resolved = effective_run_log_file(Some(Some(custom.clone())), false);
        assert_eq!(resolved, Some(custom));
    }

    #[test]
    fn cli_parse_run_without_log_flags() {
        let parsed = Cli::try_parse_from(["liquidator", "run"]).expect("run should parse");
        match parsed.command {
            Commands::Run {
                log_file, no_log_file, ..
            } => {
                assert_eq!(log_file, None);
                assert!(!no_log_file);
            }
            _ => panic!("expected run command"),
        }
    }

    #[test]
    fn cli_parse_run_log_file_flag_without_value() {
        let parsed = Cli::try_parse_from(["liquidator", "run", "--log-file"]).expect("run --log-file should parse");
        match parsed.command {
            Commands::Run { log_file, .. } => {
                assert_eq!(log_file, Some(None));
            }
            _ => panic!("expected run command"),
        }
    }

    #[test]
    fn cli_parse_run_log_file_custom_path() {
        let parsed = Cli::try_parse_from(["liquidator", "run", "--log-file", "/tmp/x.log"])
            .expect("run --log-file /tmp/x.log should parse");
        match parsed.command {
            Commands::Run { log_file, .. } => {
                assert_eq!(log_file, Some(Some(PathBuf::from("/tmp/x.log"))));
            }
            _ => panic!("expected run command"),
        }
    }

    #[test]
    fn cli_parse_run_conflicting_log_flags_fails() {
        let parsed = Cli::try_parse_from(["liquidator", "run", "--log-file", "--no-log-file"]);
        assert!(parsed.is_err(), "conflicting log flags should fail parsing");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn infer_tui_log_file_candidate_requires_existing_recent_file() {
        let tmp = TempDir::new().expect("tempdir");
        let missing = tmp.path().join("missing.log");
        assert!(!should_infer_tui_log_file(&missing));

        let existing = tmp.path().join("existing.log");
        File::create(&existing).expect("create log file");
        assert!(should_infer_tui_log_file(&existing));
    }
}
