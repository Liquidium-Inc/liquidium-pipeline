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

use super::app::{App, ConfigSummary, ExecutionRowData, ExecutionsSnapshot, WalCounts, WalSnapshot};
use super::events::UiEvent;
use super::log_source::{describe_log_source, start_log_source};
use super::logging::TerminalGuard;
use super::snapshots::{compute_profits_snapshot, fetch_balances_snapshot};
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

    let _terminal_guard = TerminalGuard::enter()?;
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend).context("create terminal")?;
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
        tokio::spawn(async move {
            let store = match SqliteWalStore::new_read_only_with_busy_timeout(&db_path, 30_000) {
                Ok(s) => Arc::new(s),
                Err(e) => {
                    let _ = ui_tx.send(UiEvent::Wal(Err(format!("db open failed: {e}"))));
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
                let res = tokio::task::spawn_blocking(move || {
                    let counts = store.status_counts().map_err(|e| e.to_string())?;
                    let rows = store.list_recent(200).map_err(|e| e.to_string())?;
                    Ok::<_, String>((counts, rows))
                })
                .await;
                match res {
                    Ok(Ok((map, rows))) => {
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
                    }
                    Err(e) => {
                        let _ = ui_tx.send(UiEvent::Wal(Err(format!("db task failed: {e}"))));
                        let _ = ui_tx.send(UiEvent::Executions(Err(format!("db task failed: {e}"))));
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
        tokio::task::spawn_blocking(move || read_input_with(&stop, &ui_tx, event::poll, event::read));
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
        low_balance_thresholds: std::env::var("LOW_BALANCE_THRESHOLDS").unwrap_or_default(),
        opportunity_filter: cfg.opportunity_account_filter.iter().map(|p| p.to_text()).collect(),
        control_socket: sock_path.display().to_string(),
        log_source: describe_log_source(&unit_name, log_file.as_deref()),
        db_path: cfg.db_path.clone(),
        export_path: cfg.export_path.clone(),
    };

    let mut app = App::new(withdraw_assets, config);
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
            UiEvent::Wal(res) => match res {
                Ok(snapshot) => {
                    app.wal = Some(snapshot);
                    app.wal_error = None;
                }
                Err(err) => {
                    app.wal_error = Some(err);
                }
            },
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

/// Forwards key and paste events until `stop` is set or the terminal fails.
/// On a poll or read error it sends `UiEvent::InputClosed` and returns, instead of retrying in a busy loop.
fn read_input_with(
    stop: &AtomicBool,
    ui_tx: &mpsc::UnboundedSender<UiEvent>,
    mut poll: impl FnMut(Duration) -> io::Result<bool>,
    mut read: impl FnMut() -> io::Result<CrosstermEvent>,
) {
    while !stop.load(Ordering::Relaxed) {
        match poll(Duration::from_millis(100)) {
            Ok(false) => continue,
            Ok(true) => {}
            Err(_) => {
                let _ = ui_tx.send(UiEvent::InputClosed);
                return;
            }
        }
        match read() {
            Ok(CrosstermEvent::Key(key)) => {
                let _ = ui_tx.send(UiEvent::Input(key));
            }
            Ok(CrosstermEvent::Paste(text)) => {
                let _ = ui_tx.send(UiEvent::Paste(text));
            }
            Ok(_) => {}
            Err(_) => {
                let _ = ui_tx.send(UiEvent::InputClosed);
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

    use super::*;

    fn eio() -> io::Error {
        io::Error::from_raw_os_error(5)
    }

    fn key(c: char) -> CrosstermEvent {
        CrosstermEvent::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE))
    }

    #[test]
    fn read_error_sends_input_closed_and_stops_reading() {
        let stop = AtomicBool::new(false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let reads = Cell::new(0);
        read_input_with(
            &stop,
            &tx,
            |_| Ok(true),
            || {
                reads.set(reads.get() + 1);
                if reads.get() == 1 { Ok(key('a')) } else { Err(eio()) }
            },
        );
        assert_eq!(reads.get(), 2);
        assert!(matches!(rx.try_recv(), Ok(UiEvent::Input(_))));
        assert!(matches!(rx.try_recv(), Ok(UiEvent::InputClosed)));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn poll_error_sends_input_closed_without_reading() {
        let stop = AtomicBool::new(false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let polls = Cell::new(0);
        read_input_with(
            &stop,
            &tx,
            |_| {
                polls.set(polls.get() + 1);
                Err(eio())
            },
            || panic!("read must not run after a poll error"),
        );
        assert_eq!(polls.get(), 1);
        assert!(matches!(rx.try_recv(), Ok(UiEvent::InputClosed)));
    }

    #[test]
    fn stop_flag_ends_reader_without_input_closed() {
        let stop = AtomicBool::new(false);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let polls = Cell::new(0);
        read_input_with(
            &stop,
            &tx,
            |_| {
                polls.set(polls.get() + 1);
                if polls.get() == 3 {
                    stop.store(true, Ordering::Relaxed);
                }
                Ok(false)
            },
            || panic!("read must not run when poll reports no input"),
        );
        assert_eq!(polls.get(), 3);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn stop_on_drop_sets_the_flag() {
        let stop = Arc::new(AtomicBool::new(false));
        drop(StopOnDrop(stop.clone()));
        assert!(stop.load(Ordering::Relaxed));
    }
}
