use candid::Nat;
use liquidium_pipeline_core::tokens::{asset_id::AssetId, chain_token_amount::ChainTokenAmount};
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Clear, Paragraph, Row, Table, Wrap};

use super::super::app::{App, BalancesPanel, WithdrawDestination, WithdrawField, WithdrawSource};
use super::super::withdraw::mexc_deposit_lookup_for_asset;
use super::super::supply_ui::{SupplyField, SupplyForm};
use crate::liquidation::supply_service::{SupplyAction, SupplyError, SupplyPhase};

pub(super) fn draw_balances(f: &mut Frame<'_>, area: Rect, app: &App) {
    let mut lines: Vec<Line> = Vec::new();
    if let Some(b) = &app.balances {
        lines.push(Line::from(format!("Updated @ {}", b.at.format("%H:%M:%S"))));
        lines.push(Line::from(
            "Keys: ↑/↓ select · w wallet withdraw · d MEXC address · D pool deposit · W pool withdraw · b refresh",
        ));
    } else {
        lines.push(Line::from("No balances yet (press 'b' to refresh)"));
    }
    if let Some(err) = &app.balances_error {
        lines.push(Line::from(Span::styled(
            format!("Balances error: {}", err),
            Style::default().fg(Color::Red),
        )));
    }

    if let Some(error) = &app.supply_history_error {
        lines.push(Line::from(Span::styled(
            format!("Supply history error: {error}"),
            Style::default().fg(Color::Red),
        )));
    }

    if app.supplies_loading {
        lines.push(Line::from("Supplies: refreshing…"));
    }
    if let Some(snapshot) = &app.supplies {
        lines.push(Line::from(format!(
            "Supplies updated @ {}",
            snapshot.at.format("%H:%M:%S")
        )));
    }
    if let Some(error) = &app.supplies_error {
        lines.push(Line::from(Span::styled(
            format!("Supplies error: {error}"),
            Style::default().fg(Color::Red),
        )));
    }

    let layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(lines.len() as u16 + 2), Constraint::Min(0)])
        .split(area);

    let header = Paragraph::new(lines)
        .block(Block::default().borders(Borders::ALL).title("Balances"))
        .wrap(Wrap { trim: false });
    f.render_widget(header, layout[0]);

    let Some(b) = &app.balances else {
        return;
    };

    let body = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(layout[1]);

    let header = Row::new(vec![
        Cell::new("Asset"),
        Cell::new("Main"),
        Cell::new("Trader"),
        Cell::new("Recovery"),
        Cell::new("Bridge"),
        Cell::new("Supplied"),
    ])
    .style(Style::default().add_modifier(Modifier::BOLD));

    let rows = b.rows.iter().enumerate().map(|(idx, r)| {
        let asset_label = format!("{}:{}", r.asset.chain, r.asset.symbol);
        let mut row = Row::new(vec![
            Cell::new(asset_label),
            Cell::new(r.main.clone()),
            Cell::new(r.trader.clone()),
            Cell::new(r.recovery.clone()),
            Cell::new(r.bridge.clone()),
            Cell::new(supplied_cell(app, &r.asset)),
        ]);
        if idx == app.balances_selected {
            row = row.style(Style::default().bg(Color::DarkGray));
        }
        row
    });

    let table = Table::new(
        rows,
        [
            Constraint::Length(16),
            Constraint::Percentage(17),
            Constraint::Percentage(17),
            Constraint::Percentage(17),
            Constraint::Percentage(17),
            Constraint::Percentage(17),
        ],
    )
    .header(header)
    .block(Block::default().borders(Borders::ALL).title("Assets"));

    f.render_widget(table, body[0]);

    if let Some(form) = &app.supply_form {
        draw_supply_form(f, body[1], app, form);
    } else {
        match app.balances_panel {
            BalancesPanel::None => draw_balances_actions(f, body[1], app),
            BalancesPanel::Withdraw => draw_withdraw(f, body[1], app),
            BalancesPanel::Deposit => draw_deposit(f, body[1], app),
        }
    }

    if matches!(app.balances_panel, BalancesPanel::Withdraw)
        && matches!(app.withdraw.editing, Some(WithdrawField::ManualDestination))
    {
        draw_withdraw_destination_popup(f, area, app);
    }
}

/// Shows the fixed request fields and the latest known supply value for its selected pool.
fn draw_supply_form(f: &mut Frame<'_>, area: Rect, app: &App, form: &SupplyForm) {
    let deposit = matches!(form.action, SupplyAction::Deposit { .. });
    let marker = |field| if form.field == field { ">" } else { " " };
    let pool = form.selected_pool();
    let mut lines = vec![
        Line::from(format!("{}:{}", form.asset.chain, form.asset.symbol)),
        Line::from(format!(
            "{} Pool: {}",
            marker(SupplyField::Pool),
            pool.map(|pool| pool.to_text()).unwrap_or_else(|| "unavailable".into())
        )),
        Line::from(format!(
            "{} {}: {:?}",
            marker(SupplyField::Account),
            if deposit { "From" } else { "To" },
            form.account()
        )),
        Line::from(format!("{} Amount: {}", marker(SupplyField::Amount), form.amount)),
        Line::from(format!("{} Submit: Enter", marker(SupplyField::Submit))),
        Line::from(""),
    ];
    let position = app.supplies.as_ref().and_then(|snapshot| {
        snapshot
            .positions
            .iter()
            .find(|position| position.asset == form.asset && Some(position.pool.principal) == pool)
    });
    if let Some(position) = position {
        let supplied = position
            .supplied
            .as_ref()
            .map(ChainTokenAmount::formatted)
            .unwrap_or_else(|error| format!("lookup failed: {error}"));
        lines.push(Line::from(format!("Supplied: {supplied}")));
        if let Ok(amount) = &position.supplied {
            let fee = ChainTokenAmount::from_raw(amount.token.clone(), amount.token.fee());
            lines.push(Line::from(format!("Ledger fee: {}", fee.formatted())));
        }
        if position.pool.frozen {
            lines.push(Line::from("Pool is frozen; requests will be refused."));
        }
    } else {
        lines.push(Line::from("Supply lookup unavailable; refresh balances."));
    }
    lines.extend([
        Line::from(""),
        Line::from("Amount: exact decimal or all."),
        Line::from(if deposit {
            "Deposit amount is sent before pool sweep fees."
        } else {
            "Withdrawal proceeds go to Main after payout fees."
        }),
        Line::from(""),
        Line::from("↑/↓ select · ←/→ change · Enter edit/save/submit · PgUp/PgDn scroll · Esc close/cancel"),
    ]);
    lines.extend(supply_status_lines(form));
    if form.editing() {
        lines.push(Line::from(
            "Editing amount: Enter saves; Esc restores the previous value.",
        ));
    }
    f.render_widget(
        Paragraph::new(lines)
            .scroll((form.scroll, 0))
            .block(Block::default().borders(Borders::ALL).title(if deposit {
                "Pool Deposit"
            } else {
                "Pool Withdraw → Main"
            }))
            .wrap(Wrap { trim: false }),
        area,
    );
}

/// Shows the request identity and distinguishes unconfirmed replies from daemon refusals.
fn supply_status_lines(form: &SupplyForm) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    if let Some(id) = form.request_id() {
        lines.push(Line::from(format!("Operation: {id}")));
        lines.push(Line::from(
            "Request fields locked; r refreshes status; Submit retries the same request.",
        ));
    }
    if let Some(reply) = &form.reply {
        match reply {
            Ok(operation) => {
                lines.push(Line::from(format!("Status: {}", operation.status())));
                match &operation.phase {
                    SupplyPhase::Completed { receipt } | SupplyPhase::Refunded { receipt } => {
                        lines.push(Line::from(format!("Receipt: {receipt}")));
                    }
                    SupplyPhase::Rejected { reason } | SupplyPhase::NeedsReview { reason, .. } => {
                        lines.push(Line::from(reason.clone()));
                    }
                    _ => {}
                }
                if let Some(note) = &operation.note {
                    lines.push(Line::from(note.clone()));
                }
            }
            Err(error @ (SupplyError::Unavailable(_) | SupplyError::Storage(_))) => {
                lines.push(Line::from(format!("Reply unconfirmed: {error}")));
            }
            Err(error) => lines.push(Line::from(format!("Daemon reply: {error}"))),
        }
    }
    lines
}

fn supplied_cell(app: &App, asset: &AssetId) -> String {
    if !asset.chain.eq_ignore_ascii_case("icp") {
        return "-".to_string();
    }
    let Some(snapshot) = &app.supplies else {
        return if app.supplies_loading {
            "loading…"
        } else if app.supplies_error.is_some() {
            "error"
        } else {
            "-"
        }
        .to_string();
    };
    let mut total = None;
    for entry in snapshot.positions.iter().filter(|entry| entry.asset == *asset) {
        let Ok(amount) = &entry.supplied else {
            return "error".to_string();
        };
        let sum = total.get_or_insert_with(|| {
            ChainTokenAmount::from_raw(
                amount.token.clone(),
                Nat::from(0u8),
            )
        });
        sum.value += amount.value.clone();
    }
    total
        .as_ref()
        .map(super::super::format::format_chain_balance)
        .unwrap_or_else(|| "-".to_string())
}

fn draw_balances_actions(f: &mut Frame<'_>, area: Rect, app: &App) {
    let mut lines: Vec<Line> = vec![
        Line::from("Actions"),
        Line::from("  w  withdraw selected"),
        Line::from("  d  MEXC deposit address"),
        Line::from("  D  deposit into selected pool"),
        Line::from("  W  withdraw supplied tokens to Main"),
        Line::from("  Esc  close panel"),
        Line::from(""),
        Line::from("Bridge accounts:"),
        Line::from(format!("  EVM source : {}", app.config.bridge_evm_address)),
        Line::from(format!("  SOL source : {}", app.config.bridge_solana_address)),
        Line::from(format!("  ICP owner  : {}", app.config.bridge_ic_owner_principal)),
        Line::from(format!("  BTC address: {}", app.config.bridge_btc_address)),
        Line::from(""),
    ];

    if let Some(balances) = &app.balances
        && let Some(selected) = balances.rows.get(app.balances_selected)
    {
        lines.push(Line::from(format!(
            "Selected: {}:{}",
            selected.asset.chain, selected.asset.symbol
        )));
        if let Some(snapshot) = &app.supplies {
            let entries = snapshot.positions.iter().filter(|entry| entry.asset == selected.asset);
            for entry in entries {
                lines.push(Line::from(format!(
                    "Pool: {}{}",
                    entry.pool.principal,
                    if entry.pool.frozen { " (frozen)" } else { "" }
                )));
                lines.push(Line::from(format!(
                    "Profile: {}",
                    snapshot
                        .profile
                        .map(|p| p.to_text())
                        .unwrap_or_else(|| "not registered".to_string())
                )));
                let amount = entry.supplied.as_ref()
                    .map(ChainTokenAmount::formatted)
                    .unwrap_or_else(|error| format!("error: {error}"));
                lines.push(Line::from(format!("Supplied: {amount}")));
            }
        }
        lines.extend(supply_history_lines(app, &selected.asset));
        lines.push(Line::from("Liquidator deposit address:"));
        if selected.asset.chain.eq_ignore_ascii_case("icp") {
            lines.push(Line::from(format!("  ICP: {}", app.config.liquidator_principal)));
        } else if selected.asset.chain.eq_ignore_ascii_case("sol") {
            lines.push(Line::from(format!("  SOL: {}", app.config.solana_address)));
        } else {
            lines.push(Line::from(format!(
                "  {}: {}",
                selected.asset.chain.to_ascii_uppercase(),
                app.config.evm_address
            )));
        }
        lines.push(Line::from(""));
    }

    if app.deposit.in_flight {
        lines.push(Line::from(Span::styled(
            "Deposit: fetching…",
            Style::default().fg(Color::Yellow),
        )));
    } else if let Some(res) = &app.deposit.last {
        match res {
            Ok(addr) => {
                lines.push(Line::from("Last deposit address:"));
                lines.push(Line::from(format!("  asset   : {}", addr.asset)));
                lines.push(Line::from(format!("  network : {}", addr.network)));
                lines.push(Line::from(format!("  address : {}", addr.address)));
                if let Some(tag) = addr.tag.as_ref()
                    && !tag.is_empty()
                {
                    lines.push(Line::from(format!("  tag     : {}", tag)));
                }
            }
            Err(err) => {
                lines.push(Line::from(Span::styled(
                    format!("Last deposit error: {}", err),
                    Style::default().fg(Color::Red),
                )));
            }
        }
    }

    let w = Paragraph::new(lines)
        .block(Block::default().borders(Borders::ALL).title("Panel"))
        .wrap(Wrap { trim: false });
    f.render_widget(w, area);
}

/// Shows saved requests for the selected token without letting another configuration appear resumable.
fn supply_history_lines(app: &App, asset: &AssetId) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    let mut history: Vec<_> = app.supply_history_for_asset(asset).collect();
    // Shows unresolved operations first so recent completed requests cannot hide them.
    history.sort_by_key(|operation| !operation.active());
    for operation in history {
        if lines.is_empty() {
            lines.push(Line::from("Pool operation history:"));
        }
        let action = match operation.request.action {
            SupplyAction::Deposit { .. } => "deposit",
            SupplyAction::Withdraw => "withdraw to Main",
        };
        let context = if app.supply_context_matches(operation) {
            ""
        } else {
            " (other owner/network)"
        };
        lines.push(Line::from(format!(
            "{}: {} {} — {}{}",
            operation.request.id,
            action,
            operation.request.amount,
            operation.status(),
            context
        )));
    }
    if !lines.is_empty() {
        lines.push(Line::from(
            "D/W reopens an active operation; terminal records allow a new request.",
        ));
        lines.push(Line::from(""));
    }
    lines
}

fn draw_deposit(f: &mut Frame<'_>, area: Rect, app: &App) {
    let mut lines: Vec<Line> = Vec::new();

    let asset = app
        .deposit
        .asset
        .as_ref()
        .map(|a| format!("{}:{}", a.chain, a.symbol))
        .unwrap_or_else(|| "-".to_string());
    let network = app.deposit.network.clone().unwrap_or_else(|| "-".to_string());
    lines.push(Line::from(format!("Asset   : {}", asset)));
    lines.push(Line::from(format!("Network : {}", network)));
    lines.push(Line::from(""));

    if app.deposit.in_flight {
        lines.push(Line::from(Span::styled(
            "Fetching deposit address…",
            Style::default().fg(Color::Yellow),
        )));
    } else if let Some(res) = &app.deposit.last {
        match res {
            Ok(addr) => {
                lines.push(Line::from(format!("Address : {}", addr.address)));
                if let Some(tag) = addr.tag.as_ref()
                    && !tag.is_empty()
                {
                    lines.push(Line::from(format!("Tag     : {}", tag)));
                }
                lines.push(Line::from(""));
                lines.push(Line::from(format!("Resolved network: {}", addr.network)));
            }
            Err(err) => {
                lines.push(Line::from(Span::styled(
                    format!("Error: {}", err),
                    Style::default().fg(Color::Red),
                )));
            }
        }
    } else {
        lines.push(Line::from(
            "Press 'd' to fetch the deposit address for the selected asset.",
        ));
    }

    lines.push(Line::from(""));
    lines.push(Line::from("Keys: d refresh · Esc close"));

    let title = match app.deposit.at.as_ref() {
        Some(ts) => format!("Deposit (updated @ {})", ts.format("%H:%M:%S")),
        None => "Deposit".to_string(),
    };

    let w = Paragraph::new(lines)
        .block(Block::default().borders(Borders::ALL).title(title))
        .wrap(Wrap { trim: false });
    f.render_widget(w, area);
}

fn draw_withdraw(f: &mut Frame<'_>, area: Rect, app: &App) {
    let mut rows: Vec<Row> = Vec::new();

    let selected_asset = app.withdraw_assets.get(app.withdraw.asset_idx);
    let is_icp_asset = selected_asset
        .map(|asset| asset.chain.eq_ignore_ascii_case("icp"))
        .unwrap_or(true);

    let source = match app.withdraw.source {
        WithdrawSource::Main => "main",
        WithdrawSource::Trader => "trader",
        WithdrawSource::Recovery => "recovery",
        WithdrawSource::Bridge => "bridge",
    };
    let destination = match app.withdraw.destination {
        WithdrawDestination::Main => "main",
        WithdrawDestination::Trader => {
            if is_icp_asset {
                "trader"
            } else {
                "trader (ICP-only)"
            }
        }
        WithdrawDestination::Recovery => {
            if is_icp_asset {
                "recovery"
            } else {
                "recovery (ICP-only)"
            }
        }
        WithdrawDestination::Bridge => "bridge",
        WithdrawDestination::Manual => "manual",
    };

    let asset_label = selected_asset
        .map(|a| format!("{}:{}", a.chain, a.symbol))
        .unwrap_or_else(|| "-".to_string());

    let manual_value = if matches!(app.withdraw.destination, WithdrawDestination::Manual) {
        if app.withdraw.manual_destination.is_empty() {
            "press Enter".to_string()
        } else {
            truncate_middle(&app.withdraw.manual_destination, 36)
        }
    } else {
        "-".to_string()
    };

    let fields: Vec<(WithdrawField, &str, String)> = vec![
        (WithdrawField::Source, "Source", source.to_string()),
        (WithdrawField::Destination, "Destination", destination.to_string()),
        (WithdrawField::ManualDestination, "Manual Dest", manual_value),
        (WithdrawField::Asset, "Asset", asset_label),
        (WithdrawField::Amount, "Amount", app.withdraw.amount.clone()),
        (
            WithdrawField::Submit,
            "Submit",
            if app.withdraw.in_flight {
                "sending…".to_string()
            } else {
                "press Enter".to_string()
            },
        ),
    ];

    for (field, label, value) in fields {
        let mut row = Row::new(vec![Cell::new(label), Cell::new(value)]);
        if field == app.withdraw.field {
            row = row.style(Style::default().bg(Color::DarkGray));
        }
        rows.push(row);
    }

    let table = Table::new(rows, [Constraint::Length(14), Constraint::Min(0)])
        .block(Block::default().borders(Borders::ALL).title("Withdraw"))
        .header(
            Row::new(vec![Cell::new("Field"), Cell::new("Value")]).style(Style::default().add_modifier(Modifier::BOLD)),
        );

    let mut footer_lines: Vec<Line> = Vec::new();
    footer_lines.push(Line::from(
        "Controls: ↑/↓ select · ←/→ change · Enter edit/submit · d deposit · Esc close/cancel",
    ));
    if !is_icp_asset {
        footer_lines.push(Line::from(
            "Destination options for non-ICP assets: main, bridge, or manual (EVM: 0x..., Solana: base58)",
        ));
    }

    footer_lines.push(Line::from(""));
    footer_lines.push(Line::from("Last withdraw result:"));
    if let Some(res) = &app.withdraw.last_result {
        match res {
            Ok(tx) => footer_lines.push(Line::from(Span::styled(
                format!("  ok: {}", tx),
                Style::default().fg(Color::Green),
            ))),
            Err(e) => footer_lines.push(Line::from(Span::styled(
                format!("  error: {}", e),
                Style::default().fg(Color::Red),
            ))),
        }
    } else {
        footer_lines.push(Line::from("  -"));
    }

    // Show MEXC deposit address for the selected withdraw asset (if available).
    if let Some(asset) = app.withdraw_assets.get(app.withdraw.asset_idx) {
        let (_, expected_network) = mexc_deposit_lookup_for_asset(asset);
        let matches = app.deposit.asset.as_ref() == Some(asset)
            && app.deposit.network.as_deref() == Some(expected_network.as_str());

        footer_lines.push(Line::from(""));
        footer_lines.push(Line::from("MEXC deposit address:"));

        if matches && app.deposit.in_flight {
            footer_lines.push(Line::from(Span::styled(
                "  fetching…",
                Style::default().fg(Color::Yellow),
            )));
        } else if matches {
            match app.deposit.last.as_ref() {
                Some(Ok(addr)) => {
                    footer_lines.push(Line::from(format!("  network : {}", addr.network)));
                    footer_lines.push(Line::from(format!("  address : {}", addr.address)));
                    if let Some(tag) = addr.tag.as_ref()
                        && !tag.is_empty()
                    {
                        footer_lines.push(Line::from(format!("  tag     : {}", tag)));
                    }
                }
                Some(Err(err)) => {
                    footer_lines.push(Line::from(Span::styled(
                        format!("  error: {}", err),
                        Style::default().fg(Color::Red),
                    )));
                    footer_lines.push(Line::from("  press 'd' to retry"));
                }
                None => {
                    footer_lines.push(Line::from("  (press 'd' to fetch)"));
                }
            }
        } else {
            footer_lines.push(Line::from("  (press 'd' to fetch)"));
        }
    }

    if app.withdraw.editing.is_some() {
        footer_lines.push(Line::from(Span::styled(
            "Editing… (Enter to save, Esc to cancel)",
            Style::default().fg(Color::Yellow),
        )));
    }
    let help_height = if app.withdraw.last_result.is_some() { 13 } else { 11 };

    let layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(0), Constraint::Length(help_height)])
        .split(area);

    f.render_widget(table, layout[0]);
    f.render_widget(
        Paragraph::new(footer_lines)
            .block(Block::default().borders(Borders::ALL).title("Help"))
            .wrap(Wrap { trim: false }),
        layout[1],
    );
}

fn draw_withdraw_destination_popup(f: &mut Frame<'_>, area: Rect, app: &App) {
    let popup = centered_rect(70, 35, area);
    f.render_widget(Clear, popup);

    let input = app.withdraw.manual_destination.as_str();

    let lines = vec![
        Line::from(Span::styled(
            "Manual Withdrawal Address",
            Style::default().add_modifier(Modifier::BOLD),
        )),
        Line::from("Paste address · Enter to save · Esc to cancel"),
        Line::from(""),
        Line::from(vec![
            Span::styled("Input: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(input.to_string()),
        ]),
    ];

    let w = Paragraph::new(lines)
        .block(Block::default().borders(Borders::ALL).title("Withdraw Address"))
        .wrap(Wrap { trim: false });
    f.render_widget(w, popup);
}

fn centered_rect(percent_x: u16, percent_y: u16, r: Rect) -> Rect {
    let vertical = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - percent_y) / 2),
            Constraint::Percentage(percent_y),
            Constraint::Percentage((100 - percent_y) / 2),
        ])
        .split(r);

    let horizontal = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - percent_x) / 2),
            Constraint::Percentage(percent_x),
            Constraint::Percentage((100 - percent_x) / 2),
        ])
        .split(vertical[1]);

    horizontal[1]
}

fn truncate_middle(s: &str, max: usize) -> String {
    if max <= 1 {
        return "…".to_string();
    }

    let len = s.chars().count();
    if len <= max {
        return s.to_string();
    }

    if max <= 3 {
        return s.chars().take(max).collect();
    }

    let head_len = (max - 1) / 2;
    let tail_len = max - 1 - head_len;
    let head: String = s.chars().take(head_len).collect();
    let tail: String = s
        .chars()
        .rev()
        .take(tail_len)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{head}…{tail}")
}

#[cfg(test)]
#[path = "../tests/supply_snapshots.rs"]
mod supply_tests;
