use candid::Nat;
use liquidium_pipeline_core::tokens::{asset_id::AssetId, chain_token_amount::ChainTokenAmount};
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Clear, Paragraph, Row, Table, Wrap};

use super::super::app::{
    App, BalancesPanel, SupplyBalance, SupplyDepositAddress, WithdrawDestination, WithdrawField, WithdrawSource,
};
use super::super::withdraw::mexc_deposit_lookup_for_asset;
use crate::liquidation::supply_service::{SupplyError, SupplyPhase};

pub(super) fn draw_balances(f: &mut Frame<'_>, area: Rect, app: &App) {
    let mut lines: Vec<Line> = Vec::new();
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

    if let Some(error) = &app.supplies_error {
        lines.push(Line::from(Span::styled(
            format!("Supplies error: {error}"),
            Style::default().fg(Color::Red),
        )));
    }

    if app.supplies_loading {
        lines.push(Line::from("Supplies: refreshing…"));
    }
    if let Some(b) = &app.balances {
        let mut updated = format!("Updated @ {}", b.at.format("%H:%M:%S"));
        if let Some(snapshot) = &app.supplies {
            updated.push_str(&format!(" · Supplies updated @ {}", snapshot.at.format("%H:%M:%S")));
        }
        lines.push(Line::from(updated));
        if let Some(details) = b.rows.get(app.balances_selected).and_then(|row| row.funding.as_ref()) {
            lines.push(Line::from(details.clone()));
        }
        lines.push(Line::from("Keys: ↑/↓ select · w transfer · d MEXC address · b refresh"));
    } else {
        lines.push(Line::from("No balances yet (press 'b' to refresh)"));
    }

    // Reserves six form rows, a wrapped ID, borders and the address panel.
    const FORM_HEIGHT: u16 = 10;
    const ADDRESS_HEIGHT: u16 = 5;
    let header_limit = if app.balances.is_some() {
        area.height.saturating_sub(FORM_HEIGHT + ADDRESS_HEIGHT).max(3)
    } else {
        area.height
    };
    let header = Paragraph::new(lines)
        .block(super::panel_block("Balances"))
        .wrap(Wrap { trim: false });
    let rows = header.line_count(area.width.saturating_sub(2)) + 2;
    let header_height = rows.min(header_limit as usize) as u16;
    let layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(header_height), Constraint::Min(0)])
        .split(area);
    f.render_widget(header, layout[0]);

    let Some(b) = &app.balances else {
        return;
    };

    let address_lines = balance_address_lines(app);
    // Keeps every panel in the same place when opening or closing a transfer.
    let address_height = layout[1].height.saturating_sub(FORM_HEIGHT).clamp(ADDRESS_HEIGHT, 18);
    let content = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(0), Constraint::Length(address_height)])
        .split(layout[1]);
    let body = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(content[0]);

    let addresses = Paragraph::new(address_lines).wrap(Wrap { trim: false });
    let height = content[1].height.saturating_sub(2);
    let rows = addresses.line_count(content[1].width.saturating_sub(2));
    let last = u16::try_from(rows).unwrap_or(u16::MAX).saturating_sub(height);
    let offset = app.address_scroll.get().min(last);
    app.address_scroll.set(offset);
    let title = if last == 0 {
        " Deposit addresses ".to_owned()
    } else {
        format!(" Deposit addresses · PgUp/PgDn · {}/{} ", offset + 1, last + 1)
    };
    f.render_widget(
        addresses.block(super::panel_block(title)).scroll((offset, 0)),
        content[1],
    );

    let header = Row::new(vec![
        Cell::new("Asset"),
        Cell::new("Main"),
        Cell::new("Trader"),
        Cell::new("Recovery"),
        Cell::new("Bridge"),
        Cell::new("Supplied"),
    ])
    .style(super::table_header_style());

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
            row = row.style(super::selection_style());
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
    .block(super::panel_block("Assets"));

    let mut state = ratatui::widgets::TableState::default();
    state.select(Some(app.balances_selected));
    f.render_stateful_widget(table, body[0], &mut state);

    match app.balances_panel {
        BalancesPanel::None => draw_balances_actions(f, body[1]),
        BalancesPanel::Withdraw => draw_withdraw(f, body[1], app),
        BalancesPanel::Deposit => draw_deposit(f, body[1], app),
    }

    if matches!(app.balances_panel, BalancesPanel::Withdraw)
        && matches!(app.withdraw.editing, Some(WithdrawField::ManualDestination))
    {
        draw_withdraw_destination_popup(f, area, app);
    }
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

/// Shows the complete deposit account returned for this pool and profile.
fn append_pool_deposit_address(lines: &mut Vec<Line<'static>>, entry: &SupplyBalance) {
    lines.push(Line::from("Pool deposit address:"));
    match &entry.deposit_address {
        SupplyDepositAddress::Available(account) => {
            lines.push(Line::from(account.to_string()));
            if entry.asset.address == crate::utils::ICP_LEDGER_PRINCIPAL {
                let subaccount = ic_ledger_types::Subaccount(account.effective_subaccount().to_owned());
                let account_id = ic_ledger_types::AccountIdentifier::new(&account.owner, &subaccount);
                lines.push(Line::from(format!("ICP account ID: {}", account_id.to_hex())));
            }
        }
        SupplyDepositAddress::ProfileMissing => {
            lines.push(Line::from("Register a profile by making a pool deposit first."))
        }
        SupplyDepositAddress::Failed(error) => lines.push(Line::from(format!("Address unavailable: {error}"))),
    }
}

/// Groups complete wallet, pool, and bridge addresses in one full-width panel.
fn balance_address_lines(app: &App) -> Vec<Line<'static>> {
    let mut wallet = Vec::new();
    let mut pools = Vec::new();
    let mut bridge = Vec::new();
    let selected = if matches!(app.balances_panel, BalancesPanel::Withdraw) {
        app.withdraw_assets.get(app.withdraw.asset_idx)
    } else {
        app.balances
            .as_ref()
            .and_then(|balances| balances.rows.get(app.balances_selected))
            .map(|row| &row.asset)
    };
    if let Some(asset) = selected {
        wallet.push(Line::from(Span::styled(
            format!("Wallet deposit · {} · {}", asset.chain, asset.symbol),
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        )));
        let address = if asset.chain.eq_ignore_ascii_case("icp") {
            &app.config.liquidator_principal
        } else if asset.chain.eq_ignore_ascii_case("sol") {
            &app.config.solana_address
        } else {
            &app.config.evm_address
        };
        wallet.push(Line::from(address.clone()));
        if let Some(snapshot) = &app.supplies {
            for entry in snapshot.positions.iter().filter(|entry| entry.asset == *asset) {
                pools.push(Line::from(Span::styled(
                    format!(
                        "Pool · {}{}",
                        asset.symbol,
                        if entry.pool.frozen { " · frozen" } else { "" }
                    ),
                    Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
                )));
                pools.push(Line::from(format!("Pool: {}", entry.pool.principal)));
                if let Some(profile) = snapshot.profile {
                    pools.push(Line::from(format!("Profile: {profile}")));
                }
                let amount = entry
                    .supplied
                    .as_ref()
                    .map(ChainTokenAmount::formatted)
                    .unwrap_or_else(|error| format!("error: {error}"));
                pools.push(Line::from(Span::styled(
                    format!("Supplied: {amount}"),
                    Style::default().fg(Color::Green),
                )));
                append_pool_deposit_address(&mut pools, entry);
                if let Some(claims) = &entry.claims {
                    pools.push(Line::from(claims.clone()));
                }
                pools.push(Line::from(""));
            }
        }
        if pools.is_empty() {
            pools.push(Line::from(if app.supplies_loading {
                "Loading pools…"
            } else {
                "No pool available for this asset"
            }));
        }
    } else {
        wallet.push(Line::from("Select an asset above"));
        pools.push(Line::from("Select an asset above"));
    }
    bridge.push(Line::from(Span::styled(
        "Bridge accounts",
        Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
    )));
    for (label, address) in [
        ("EVM", &app.config.bridge_evm_address),
        ("Solana", &app.config.bridge_solana_address),
        ("ICP owner", &app.config.bridge_ic_owner_principal),
        ("Bitcoin", &app.config.bridge_btc_address),
    ] {
        bridge.push(Line::from(vec![
            Span::styled(format!("{label:<14}"), Style::default().fg(Color::DarkGray)),
            Span::raw(address.clone()),
        ]));
    }
    if let Some(asset) = selected {
        let (_, network) = mexc_deposit_lookup_for_asset(asset);
        if app.deposit.asset.as_ref() == Some(asset) && app.deposit.network.as_ref() == Some(&network) {
            if app.deposit.in_flight {
                bridge.push(Line::from("MEXC address: fetching…"));
            } else if let Some(result) = &app.deposit.last {
                match result {
                    Ok(address) => {
                        bridge.push(Line::from(format!("MEXC · {}: {}", address.network, address.address)));
                        if let Some(tag) = &address.tag {
                            bridge.push(Line::from(format!("MEXC tag: {tag}")));
                        }
                    }
                    Err(error) => bridge.push(Line::from(format!("MEXC address: {error}"))),
                }
            }
        }
    }
    wallet.push(Line::from(""));
    wallet.extend(pools);
    wallet.extend(bridge);
    wallet
}

fn draw_balances_actions(f: &mut Frame<'_>, area: Rect) {
    let lines = vec![
        Line::from(""),
        Line::from(vec![
            Span::styled("w    ", Style::default().fg(Color::Cyan)),
            Span::raw("Transfer"),
        ]),
        Line::from(vec![
            Span::styled("d    ", Style::default().fg(Color::Cyan)),
            Span::raw("MEXC address"),
        ]),
        Line::from(vec![
            Span::styled("b    ", Style::default().fg(Color::Cyan)),
            Span::raw("Refresh"),
        ]),
        Line::from(vec![
            Span::styled("↑/↓  ", Style::default().fg(Color::Cyan)),
            Span::raw("Select asset"),
        ]),
    ];
    f.render_widget(
        Paragraph::new(lines)
            .block(super::panel_block(" Actions "))
            .wrap(Wrap { trim: false }),
        area,
    );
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
        .block(super::panel_block(title))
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
        WithdrawSource::Main => "main".to_string(),
        WithdrawSource::Trader => "trader".to_string(),
        WithdrawSource::Recovery => "recovery".to_string(),
        WithdrawSource::Bridge => "bridge".to_string(),
        WithdrawSource::Supplied(pool) => format!("supplied ({})", truncate_middle(&pool.to_text(), 14)),
    };
    let destination = match app.withdraw.destination {
        WithdrawDestination::Main => "main".to_string(),
        WithdrawDestination::Resupply => "resupply (auto deposit)".to_string(),
        WithdrawDestination::Trader => if is_icp_asset { "trader" } else { "trader (ICP-only)" }.to_string(),
        WithdrawDestination::Recovery => if is_icp_asset {
            "recovery"
        } else {
            "recovery (ICP-only)"
        }
        .to_string(),
        WithdrawDestination::Bridge => "bridge".to_string(),
        WithdrawDestination::Manual => "manual".to_string(),
        WithdrawDestination::Supplied(pool) => format!("supplied ({})", truncate_middle(&pool.to_text(), 14)),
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
            row = row.style(super::selection_style());
        }
        rows.push(row);
    }

    let table = Table::new(rows, [Constraint::Length(14), Constraint::Min(0)]);
    let mut status_lines: Vec<Line> = Vec::new();
    let pool = match (app.withdraw.source, app.withdraw.destination) {
        (WithdrawSource::Supplied(pool), _) | (_, WithdrawDestination::Supplied(pool)) => Some(pool),
        _ => None,
    };
    let saved = pool.and_then(|pool| app.active_supply_operation(pool));
    let reply = app.withdraw.supply_result.as_ref().filter(|_| {
        !app.withdraw.in_flight
            && pool.is_some()
            && app
                .withdraw
                .supply_request
                .as_ref()
                .is_none_or(|request| Some(request.pool) == pool)
    });
    let unconfirmed = match reply {
        Some(Err(SupplyError::Unavailable(_) | SupplyError::Storage(_))) => app.withdraw.supply_request.as_ref(),
        Some(Err(SupplyError::Busy | SupplyError::AtCapacity)) => app
            .withdraw
            .supply_request
            .as_ref()
            .filter(|request| app.supply_request_uncertain(&request.id)),
        _ => None,
    };
    let operation = reply
        .and_then(|reply| reply.as_ref().ok())
        .or(saved)
        .filter(|op| unconfirmed.is_none_or(|request| request.id == op.request.id));
    let request = unconfirmed.or_else(|| operation.map(|op| &op.request));
    if let Some(request) = request {
        status_lines.push(Line::from(request.id.as_str()));
    }
    if let Some(Err(error)) = reply {
        let message = match error {
            SupplyError::Invalid(reason) => reason.clone(),
            _ => error.to_string(),
        };
        status_lines.push(Line::from(Span::styled(message, Style::default().fg(Color::Red))));
    }
    if let Some(operation) = operation {
        match &operation.phase {
            SupplyPhase::Accepted { withdrawal } => {
                if let Some(token) = &operation.token {
                    let amount = ChainTokenAmount::from_raw(token.clone(), withdrawal.amount.clone());
                    status_lines.push(Line::from(format!("Accepted: {}", amount.formatted())));
                }
                status_lines.push(Line::from(format!("Outflow: {}", withdrawal.outflow_id)));
            }
            SupplyPhase::Rejected { reason }
            | SupplyPhase::NeedsReview { reason, .. } => {
                status_lines.push(Line::from(reason.clone()));
            }
            SupplyPhase::Completed { receipt } | SupplyPhase::Refunded { receipt } => {
                status_lines.push(Line::from(format!("Receipt: {receipt}")));
            }
            _ => {}
        }
        status_lines.push(Line::from(format!("Requested amount: {}", operation.request.amount)));
    }
    if pool.is_none()
        && let Some(result) = &app.withdraw.last_result
    {
        let (message, color) = match result {
            Ok(receipt) => (format!("Sent: {receipt}"), Color::Green),
            Err(error) => (format!("Error: {error}"), Color::Red),
        };
        status_lines.push(Line::from(Span::styled(message, Style::default().fg(color))));
    }

    let mut block = super::panel_block("Withdraw");
    if unconfirmed.is_some() {
        block = block.title_bottom("Check ID before retrying");
    } else if let Some(operation) = operation {
        block = block.title_bottom(operation.status());
    }
    let inner = block.inner(area);
    f.render_widget(block, area);
    let status_rows = match request {
        Some(request) => request.id.len().div_ceil(usize::from(inner.width.max(1))) as u16,
        None if matches!(reply, Some(Err(_))) => 2,
        None => 0,
    };
    let field_height = 7.min(inner.height.saturating_sub(status_rows));
    let table = if field_height >= 7 {
        table.header(Row::new(vec![Cell::new("Field"), Cell::new("Value")]).style(super::table_header_style()))
    } else {
        table
    };
    let content = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(field_height), Constraint::Min(0)])
        .split(inner);
    f.render_widget(table, content[0]);
    f.render_widget(Paragraph::new(status_lines).wrap(Wrap { trim: false }), content[1]);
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
        .block(super::panel_block("Withdraw Address"))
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
