//! The TUI's main loop: terminal setup, background feeds and the event dispatch.
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context as _;
use chrono::Local;
use crossterm::event::{self, Event as CrosstermEvent};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use solana_sdk::{signature::Keypair, signer::Signer};
use tokio::sync::mpsc;

use crate::commands::liquidation_loop::LoopControl;
use crate::commands::tui::TuiOptions;
use crate::context::init_context_best_effort;
use crate::persistance::sqlite::SqliteWalStore;
use crate::liquidation::supply_service::SupplyPhase;

use super::app::{
    App, ConfigSummary, ExecutionRowData, ExecutionsSnapshot, ShareProfileStatus, WalCounts, WalSnapshot,
};
use super::events::UiEvent;
use super::log_source::{describe_log_source, start_log_source};
use super::logging::TerminalGuard;
use super::snapshots::{compute_profits_snapshot, fetch_balances_snapshot, fetch_share_profile, refresh_supplies};
use super::views::draw_ui;
use super::withdraw::build_withdrawable_assets;
use super::{input, withdraw};

pub async fn run(opts: TuiOptions) -> anyhow::Result<()> {
    let sock_path = opts.sock_path;
    let unit_name = opts.unit_name;
    let log_file = opts.log_file;

    let (ui_tx, mut ui_rx) = mpsc::unbounded_channel::<UiEvent>();
    let log_control = start_log_source(ui_tx.clone(), unit_name.clone(), log_file.clone());

    let ctx = init_context_best_effort()
        .await
        .map_err(|e| anyhow::anyhow!("init context failed: {e}"))?;
    let ctx = Arc::new(ctx);

    if let Err(error) = super::supply_runtime::initialize(&ctx, &sock_path).await {
        tracing::warn!("manual supply journal initialization failed: {error}");
    }

    let _terminal_guard = TerminalGuard::enter()?;
    // Opened before the keyboard thread starts, so a hangup right after startup is still seen on the same terminal.
    let mut hangup_probe = CrosstermInput::new();
    let reader_input = CrosstermInput::new();
    let backend = CrosstermBackend::new(io::stdout());
    // Never dropped: ratatui's destructor prints with `eprintln!`, which panics on a dead terminal and blocks the exit.
    // `TerminalGuard` restores the cursor and screen instead.
    let mut terminal = std::mem::ManuallyDrop::new(Terminal::new(backend).context("create terminal")?);
    terminal.clear().ok();

    // Ticks
    {
        let ui_tx = ui_tx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(250));
            loop {
                interval.tick().await;
                if ui_tx.send(UiEvent::Tick).is_err() {
                    break;
                }
            }
        });
    }

    let stop = Arc::new(AtomicBool::new(false));
    let _stop_on_exit = StopOnDrop(stop.clone());

    // WAL polling (read-only).
    {
        let ui_tx = ui_tx.clone();
        let stop = stop.clone();
        let db_path = ctx.config.db_path.clone();
        let socket = sock_path.clone();
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let store = match SqliteWalStore::new_read_only_with_busy_timeout(&db_path, 30_000) {
                Ok(s) => Arc::new(s),
                Err(e) => {
                    let _ = ui_tx.send(UiEvent::Wal(Err(format!("db open failed: {e}"))));
                    let _ = ui_tx.send(UiEvent::SupplyHistory {
                        started_at: Instant::now(),
                        result: Err(format!("db open failed: {e}")),
                    });
                    return;
                }
            };

            let mut interval = tokio::time::interval(Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut holding_recovery_cursor = 0;
            loop {
                interval.tick().await;
                if stop.load(Ordering::Relaxed) {
                    break;
                }

                let store = store.clone();
                let history_started_at = Instant::now();
                let res = tokio::task::spawn_blocking(move || {
                    let counts = store.status_counts().map_err(|e| e.to_string())?;
                    let rows = store.list_recent(200).map_err(|e| e.to_string())?;
                    // Reads supply history independently so its errors do not hide execution rows.
                    let supply_history = store.recent_supply_operations().map_err(|error| error.to_string());
                    Ok::<_, String>((counts, rows, supply_history))
                })
                .await;
                let advance_supply = match &res {
                    Ok(Ok((_, _, Ok(operations)))) => operations
                        .iter()
                        .any(|op| op.active() && !matches!(op.phase, SupplyPhase::NeedsReview { .. })),
                    _ => false,
                };
                match res {
                    Ok(Ok((map, rows, supply_history))) => {
                        let _ = ui_tx.send(UiEvent::SupplyHistory {
                            started_at: history_started_at,
                            result: supply_history,
                        });
                        let snapshot = WalSnapshot {
                            counts: WalCounts::from_map(&map),
                            at: Local::now(),
                        };
                        let _ = ui_tx.send(UiEvent::Wal(Ok(snapshot)));
                        let rows = rows
                            .into_iter()
                            .map(|row| ExecutionRowData {
                                liq_id: row.id,
                                status: row.status,
                                attempt: row.attempt,
                                error_count: row.error_count,
                                last_error: row.last_error,
                                created_at: row.created_at,
                                updated_at: row.updated_at,
                                meta_json: row.meta_json,
                            })
                            .collect();
                        let exec_snapshot = ExecutionsSnapshot { rows, at: Local::now() };
                        let _ = ui_tx.send(UiEvent::Executions(Ok(exec_snapshot)));
                    }
                    Ok(Err(e)) => {
                        let _ = ui_tx.send(UiEvent::Wal(Err(format!("db query failed: {e}"))));
                        let _ = ui_tx.send(UiEvent::Executions(Err(format!("db query failed: {e}"))));
                        let _ = ui_tx.send(UiEvent::SupplyHistory {
                            started_at: history_started_at,
                            result: Err(format!("db query failed: {e}")),
                        });
                    }
                    Err(e) => {
                        let _ = ui_tx.send(UiEvent::Wal(Err(format!("db task failed: {e}"))));
                        let _ = ui_tx.send(UiEvent::Executions(Err(format!("db task failed: {e}"))));
                        let _ = ui_tx.send(UiEvent::SupplyHistory {
                            started_at: history_started_at,
                            result: Err(format!("db task failed: {e}")),
                        });
                    }
                }
                // Reuses this poller's cycle to advance local requests without starting a liquidation daemon.
                if advance_supply {
                    if let Err(error) =
                        super::supply_runtime::advance(ctx.clone(), &socket, &mut holding_recovery_cursor).await
                    {
                        tracing::warn!("manual supply step failed: {error}");
                    }
                }
            }
        });
    }

    // Scanner/control state polling (read-only, separate from execution WAL).
    {
        let ui_tx = ui_tx.clone();
        let stop = stop.clone();
        let db_path = ctx.config.db_path.clone();
        tokio::spawn(async move {
            let store = match SqliteWalStore::new_read_only_with_busy_timeout(&db_path, 30_000) {
                Ok(store) => Arc::new(store),
                Err(error) => {
                    let _ = ui_tx.send(UiEvent::DaemonPaused(Err(format!("control state db open failed: {error}"))));
                    return;
                }
            };

            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                interval.tick().await;
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let store = store.clone();
                let result =
                    tokio::task::spawn_blocking(move || store.daemon_paused().map_err(|e| e.to_string())).await;
                match result {
                    Ok(Ok(paused)) => {
                        let _ = ui_tx.send(UiEvent::DaemonPaused(Ok(paused)));
                    }
                    Ok(Err(error)) => {
                        let _ = ui_tx.send(UiEvent::DaemonPaused(Err(format!("control state db query failed: {error}"))));
                    }
                    Err(error) => {
                        let _ = ui_tx.send(UiEvent::DaemonPaused(Err(format!("control state db task failed: {error}"))));
                    }
                }
            }
        });
    }

    // Share profile polling is read-only and runs independently of the terminal.
    {
        let ui_tx = ui_tx.clone();
        let stop = stop.clone();
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(30));
            loop {
                interval.tick().await;
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let result = fetch_share_profile(&ctx).await;
                if ui_tx.send(UiEvent::ShareProfile(result)).is_err() {
                    break;
                }
            }
        });
    }

    // Profit polling (from executions.csv)
    {
        let ui_tx = ui_tx.clone();
        let stop = stop.clone();
        let export_path = ctx.config.export_path.clone();
        let registry = ctx.registry.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            loop {
                interval.tick().await;
                if stop.load(Ordering::Relaxed) {
                    break;
                }

                let export_path = export_path.clone();
                let registry = registry.clone();
                let res = tokio::task::spawn_blocking(move || compute_profits_snapshot(&export_path, &registry)).await;
                match res {
                    Ok(Ok(snapshot)) => {
                        let _ = ui_tx.send(UiEvent::Profits(Ok(snapshot)));
                    }
                    Ok(Err(e)) => {
                        let _ = ui_tx.send(UiEvent::Profits(Err(e)));
                    }
                    Err(e) => {
                        let _ = ui_tx.send(UiEvent::Profits(Err(format!("profit task failed: {e}"))));
                    }
                }
            }
        });
    }

    // Keyboard reader (blocking)
    {
        let ui_tx = ui_tx.clone();
        let stop = stop.clone();
        let mut reader_input = reader_input;
        tokio::task::spawn_blocking(move || read_input_with(&stop, &ui_tx, &mut reader_input));
    }

    let withdraw_assets = build_withdrawable_assets(&ctx);
    let cfg = &ctx.config;
    let solana_address = Keypair::new_from_array(cfg.solana_private_key_bytes)
        .pubkey()
        .to_string();
    let bridge_solana_address = Keypair::new_from_array(cfg.bridge_solana_private_key_bytes)
        .pubkey()
        .to_string();
    let config = ConfigSummary {
        ic_url: cfg.ic_url.clone(),
        lending_canister: cfg.lending_canister.to_text(),
        icpswap_factory: cfg.icpswap_factory_canister.to_text(),
        liquidator_principal: cfg.liquidator_principal.to_text(),
        trader_principal: cfg.trader_principal.to_text(),
        evm_address: ctx.evm_address.clone(),
        solana_address,
        bridge_evm_address: cfg.bridge_evm_address.clone(),
        bridge_solana_address,
        bridge_ic_owner_principal: cfg.bridge_ic_owner_principal.to_text(),
        bridge_btc_address: cfg.bridge_btc_address.clone(),
        enabled_swap_venues: cfg.enabled_swap_venues.join(","),
        max_dex_slippage_bps: cfg.max_allowed_dex_slippage,
        max_cex_slippage_bps: cfg.max_allowed_cex_slippage_bps,
        bad_debt_collateral_slippage_bps: cfg.bad_debt_collateral_slippage_bps,
        buy_bad_debt: cfg.buy_bad_debt,
        share_payout_enabled: cfg.share_payout_enabled,
        share_profile: ShareProfileStatus::Loading,
        low_balance_thresholds: std::env::var("LOW_BALANCE_THRESHOLDS").unwrap_or_default(),
        opportunity_filter: cfg.opportunity_account_filter.iter().map(|p| p.to_text()).collect(),
        control_socket: sock_path.display().to_string(),
        log_source: describe_log_source(&unit_name, log_file.as_deref()),
        db_path: cfg.db_path.clone(),
        export_path: cfg.export_path.clone(),
    };

    let mut app = App::new(withdraw_assets, config);
    refresh_supplies(&mut app, ctx.clone(), &ui_tx);
    if let Ok(size) = terminal.size() {
        app.update_log_viewport_widths(size);
    }
    {
        let ui_tx = ui_tx.clone();
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let snapshot = fetch_balances_snapshot(ctx).await;
            let _ = ui_tx.send(UiEvent::Balances(snapshot));
        });
    }

    loop {
        // The keyboard thread can be stuck inside crossterm on a hangup, so the main loop checks before every draw.
        if hangup_probe.hung_up() {
            break;
        }
        if let Ok(size) = terminal.size() {
            app.update_log_viewport_widths(size);
        }
        terminal.draw(|f| draw_ui(f, &app)).context("draw UI")?;

        let Some(ev) = ui_rx.recv().await else {
            break;
        };

        match ev {
            UiEvent::Tick => {
                app.last_tick = Instant::now();
            }
            UiEvent::AppendLogLines(lines) => app.append_logs(lines),
            UiEvent::PrependLogLines(lines) => app.prepend_logs(lines),
            UiEvent::DaemonPaused(res) => {
                if let Ok(is_paused) = res {
                    if !matches!(app.engine, LoopControl::Stopping) {
                        app.engine = if is_paused {
                            LoopControl::Paused
                        } else {
                            LoopControl::Running
                        };
                    }
                }
            }
            UiEvent::ShareProfile(result) => {
                app.config.share_profile = match result {
                    Ok(Some(profile)) => ShareProfileStatus::Available(profile),
                    Ok(None) => ShareProfileStatus::Missing,
                    Err(error) => ShareProfileStatus::Unavailable(error),
                };
            }
            UiEvent::Wal(res) => match res {
                Ok(snapshot) => {
                    app.wal = Some(snapshot);
                    app.wal_error = None;
                }
                Err(err) => {
                    app.wal_error = Some(err);
                }
            },
            UiEvent::Supplies(result) => app.apply_supplies(result),
            UiEvent::SupplyHistory { started_at, result } => app.apply_supply_history(started_at, result),
            UiEvent::Balances(res) => match res {
                Ok(snapshot) => {
                    app.balances = Some(snapshot);
                    app.balances_error = None;
                    app.balances_selected = app
                        .balances
                        .as_ref()
                        .map(|b| b.rows.len().saturating_sub(1).min(app.balances_selected))
                        .unwrap_or(0);
                }
                Err(err) => {
                    app.balances_error = Some(err);
                }
            },
            UiEvent::Profits(res) => match res {
                Ok(snapshot) => {
                    app.profits = Some(snapshot);
                    app.profits_error = None;
                }
                Err(err) => {
                    app.profits_error = Some(err);
                }
            },
            UiEvent::Executions(res) => match res {
                Ok(snapshot) => app.set_executions(snapshot),
                Err(err) => {
                    app.executions_error = Some(err);
                }
            },
            UiEvent::SupplyReply { id, result } => app.apply_supply_reply(&id, result),
            UiEvent::Withdraw(res) => {
                app.withdraw.in_flight = false;
                match &res {
                    Ok(tx) => app.push_log(format!("withdraw: sent (tx={})", tx)),
                    Err(err) => app.push_log(format!("withdraw: failed ({})", err)),
                }
                app.withdraw.last_result = Some(res);
            }
            UiEvent::Deposit { request, result } => withdraw::apply_deposit_reply(&mut app, request, result),
            UiEvent::Input(key) => {
                if input::handle_key(&mut app, key, sock_path.as_path(), &log_control, &ui_tx, &ctx).await? {
                    break;
                }
            }
            UiEvent::Paste(text) => {
                input::handle_paste(&mut app, text);
            }
            UiEvent::InputClosed => break,
        }

        if app.should_quit {
            break;
        }
    }

    stop.store(true, Ordering::Relaxed);
    log_control.shutdown();
    Ok(())
}

/// Sets the stop flag when dropped, so the background readers also end when `run` returns early with an error.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Pause after a failed terminal poll or read, so a broken terminal cannot spin a CPU.
const INPUT_ERROR_PAUSE: Duration = Duration::from_millis(100);
/// Consecutive failed polls or reads after which the reader treats the terminal as gone (about two seconds).
const MAX_INPUT_ERRORS: u32 = 20;

/// Terminal calls the keyboard reader makes, so tests can fake a failing terminal.
trait InputSource {
    /// True when the terminal has hung up, for example after its session was closed.
    fn hung_up(&mut self) -> bool;
    fn poll(&mut self, timeout: Duration) -> io::Result<bool>;
    fn read(&mut self) -> io::Result<CrosstermEvent>;
    fn pause(&mut self, duration: Duration);
}

/// Reads the real terminal through crossterm.
struct CrosstermInput {
    #[cfg(target_os = "linux")]
    tty: TtyHandle,
}

/// The terminal crossterm reads: stdin when it is a terminal, otherwise `/dev/tty`.
#[cfg(target_os = "linux")]
enum TtyHandle {
    Stdin,
    DevTty(std::fs::File),
    /// Stdin is not a terminal and `/dev/tty` could not be opened, so there is no terminal left to read.
    Missing,
}

impl CrosstermInput {
    fn new() -> Self {
        Self {
            #[cfg(target_os = "linux")]
            // SAFETY: `isatty` only inspects the descriptor.
            tty: if unsafe { libc::isatty(libc::STDIN_FILENO) } == 1 {
                TtyHandle::Stdin
            } else {
                std::fs::File::open("/dev/tty").map_or(TtyHandle::Missing, TtyHandle::DevTty)
            },
        }
    }
}

impl InputSource for CrosstermInput {
    #[cfg(target_os = "linux")]
    fn hung_up(&mut self) -> bool {
        use std::os::fd::AsRawFd;
        let fd = match &self.tty {
            TtyHandle::Stdin => libc::STDIN_FILENO,
            TtyHandle::DevTty(tty) => tty.as_raw_fd(),
            TtyHandle::Missing => return true,
        };
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` is a valid pollfd for the duration of the call, and a zero timeout never blocks.
        let ready = unsafe { libc::poll(&mut pfd, 1, 0) };
        ready > 0 && pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0
    }

    #[cfg(not(target_os = "linux"))]
    fn hung_up(&mut self) -> bool {
        false
    }

    fn poll(&mut self, timeout: Duration) -> io::Result<bool> {
        event::poll(timeout)
    }

    fn read(&mut self) -> io::Result<CrosstermEvent> {
        event::read()
    }

    fn pause(&mut self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

/// Forwards key and paste events until `stop` is set or the terminal is gone.
/// Sends `UiEvent::InputClosed` and returns on a hangup or after `MAX_INPUT_ERRORS` failures in a row.
fn read_input_with(stop: &AtomicBool, ui_tx: &mpsc::UnboundedSender<UiEvent>, input: &mut impl InputSource) {
    let mut errors = 0;
    while !stop.load(Ordering::Relaxed) {
        // crossterm 0.27 loops forever inside `poll` on a hung-up terminal, so this check runs before it.
        if input.hung_up() {
            let _ = ui_tx.send(UiEvent::InputClosed);
            return;
        }
        let result = match input.poll(Duration::from_millis(100)) {
            Ok(false) => Ok(()),
            Ok(true) => input.read().map(|event| match event {
                CrosstermEvent::Key(key) => {
                    let _ = ui_tx.send(UiEvent::Input(key));
                }
                CrosstermEvent::Paste(text) => {
                    let _ = ui_tx.send(UiEvent::Paste(text));
                }
                _ => {}
            }),
            Err(err) => Err(err),
        };
        match result {
            Ok(()) => errors = 0,
            Err(_) => {
                errors += 1;
                if errors >= MAX_INPUT_ERRORS {
                    let _ = ui_tx.send(UiEvent::InputClosed);
                    return;
                }
                input.pause(INPUT_ERROR_PAUSE);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use super::*;

    /// One scripted terminal call result.
    enum Step {
        HungUp,
        Poll(io::Result<bool>),
        Read(io::Result<CrosstermEvent>),
    }

    /// Replays scripted results and panics when the reader makes a call past the end of the script.
    struct FakeInput {
        steps: VecDeque<Step>,
        pauses: u32,
        stop_when_done: Option<Arc<AtomicBool>>,
    }

    impl FakeInput {
        fn new(steps: Vec<Step>) -> Self {
            Self {
                steps: steps.into(),
                pauses: 0,
                stop_when_done: None,
            }
        }

        fn next_step(&mut self) -> Option<Step> {
            let step = self.steps.pop_front();
            if self.steps.is_empty()
                && let Some(stop) = &self.stop_when_done
            {
                stop.store(true, Ordering::Relaxed);
            }
            step
        }
    }

    impl InputSource for FakeInput {
        fn hung_up(&mut self) -> bool {
            if matches!(self.steps.front(), Some(Step::HungUp)) {
                self.steps.pop_front();
                return true;
            }
            false
        }

        fn poll(&mut self, _timeout: Duration) -> io::Result<bool> {
            match self.next_step() {
                Some(Step::Poll(result)) => result,
                _ => panic!("unexpected poll"),
            }
        }

        fn read(&mut self) -> io::Result<CrosstermEvent> {
            match self.next_step() {
                Some(Step::Read(result)) => result,
                _ => panic!("unexpected read"),
            }
        }

        fn pause(&mut self, _duration: Duration) {
            self.pauses += 1;
        }
    }

    fn eio() -> io::Error {
        io::Error::from_raw_os_error(libc::EIO)
    }

    fn key(c: char) -> CrosstermEvent {
        CrosstermEvent::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE))
    }

    #[test]
    fn hangup_sends_input_closed_without_polling() {
        let stop = AtomicBool::new(false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut input = FakeInput::new(vec![Step::Poll(Ok(true)), Step::Read(Ok(key('a'))), Step::HungUp]);
        read_input_with(&stop, &tx, &mut input);
        assert!(matches!(rx.try_recv(), Ok(UiEvent::Input(_))));
        assert!(matches!(rx.try_recv(), Ok(UiEvent::InputClosed)));
        assert!(input.steps.is_empty());
    }

    #[test]
    fn repeated_read_errors_pause_then_close_input() {
        let stop = AtomicBool::new(false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut steps = Vec::new();
        for _ in 0..MAX_INPUT_ERRORS {
            steps.push(Step::Poll(Ok(true)));
            steps.push(Step::Read(Err(eio())));
        }
        let mut input = FakeInput::new(steps);
        read_input_with(&stop, &tx, &mut input);
        assert_eq!(input.pauses, MAX_INPUT_ERRORS - 1);
        assert!(matches!(rx.try_recv(), Ok(UiEvent::InputClosed)));
        assert!(input.steps.is_empty());
    }

    #[test]
    fn a_success_resets_the_error_count() {
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut steps = Vec::new();
        for _ in 0..MAX_INPUT_ERRORS - 1 {
            steps.push(Step::Poll(Err(eio())));
        }
        steps.push(Step::Poll(Ok(false)));
        for _ in 0..MAX_INPUT_ERRORS - 1 {
            steps.push(Step::Poll(Err(eio())));
        }
        let mut input = FakeInput::new(steps);
        input.stop_when_done = Some(stop.clone());
        read_input_with(&stop, &tx, &mut input);
        assert_eq!(input.pauses, 2 * (MAX_INPUT_ERRORS - 1));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn stop_flag_ends_reader_without_input_closed() {
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut input = FakeInput::new(vec![Step::Poll(Ok(false)), Step::Poll(Ok(false))]);
        input.stop_when_done = Some(stop.clone());
        read_input_with(&stop, &tx, &mut input);
        assert!(rx.try_recv().is_err());
        assert!(input.steps.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn closed_pipe_reads_as_hung_up() {
        let mut fds = [0; 2];
        // SAFETY: `fds` has room for the two descriptors `pipe` writes.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        // SAFETY: closes the write end this test owns.
        unsafe { libc::close(fds[1]) };
        // SAFETY: the read end is a fresh descriptor this test owns, and `File` closes it on drop.
        let read_end = unsafe { <std::fs::File as std::os::fd::FromRawFd>::from_raw_fd(fds[0]) };
        let mut input = CrosstermInput {
            tty: TtyHandle::DevTty(read_end),
        };
        assert!(input.hung_up());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn missing_terminal_reads_as_hung_up() {
        let mut input = CrosstermInput {
            tty: TtyHandle::Missing,
        };
        assert!(input.hung_up());
    }

    #[test]
    fn stop_on_drop_sets_the_flag() {
        let stop = Arc::new(AtomicBool::new(false));
        drop(StopOnDrop(stop.clone()));
        assert!(stop.load(Ordering::Relaxed));
    }
}
