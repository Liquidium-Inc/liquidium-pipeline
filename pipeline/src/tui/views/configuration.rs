use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Wrap};
use unicode_width::UnicodeWidthStr;

use super::super::app::{App, ConfigSummary, ShareProfileStatus};

pub(super) fn draw_configuration(f: &mut Frame<'_>, area: Rect, app: &App) {
    let buy_bad_debt = if app.config.buy_bad_debt {
        Span::styled("true", Style::default().fg(Color::Red).add_modifier(Modifier::BOLD))
    } else {
        Span::styled("false", Style::default().fg(Color::Green))
    };

    let mut lines = vec![
        Line::from(format!("Control socket: {}", app.config.control_socket)),
        Line::from(app.config.log_source.clone()),
        Line::from(""),
        Line::from(vec![
            Span::styled("Venues: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(app.config.enabled_swap_venues.clone()),
            Span::raw(" · "),
            Span::styled("DEX/CEX: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(format!(
                "{}/{} bps",
                app.config.max_dex_slippage_bps, app.config.max_cex_slippage_bps
            )),
            Span::raw(" · "),
            Span::styled("Bad Debt: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(format!("{} bps", app.config.bad_debt_collateral_slippage_bps)),
        ]),
        Line::from(vec![
            Span::styled("BUY_BAD_DEBT: ", Style::default().add_modifier(Modifier::BOLD)),
            buy_bad_debt,
        ]),
        share_payout_line(&app.config, None),
        Line::from(vec![
            Span::styled("LOW_BALANCE_THRESHOLDS: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::raw(if app.config.low_balance_thresholds.trim().is_empty() {
                "unset (token defaults)".to_string()
            } else {
                app.config.low_balance_thresholds.clone()
            }),
        ]),
        Line::from("  Token units; omitted symbols use defaults. Requires SLACK_WEBHOOK_URL."),
        Line::from("  Example: ckETH=0.01,ETH=0.02"),
        Line::from(""),
        Line::from(format!("Network: {}", app.config.ic_url)),
        Line::from(format!("LENDING_CANISTER: {}", app.config.lending_canister)),
        Line::from(format!("ICPSWAP_FACTORY_CANISTER: {}", app.config.icpswap_factory)),
        Line::from(format!("Liquidator principal: {}", app.config.liquidator_principal)),
        Line::from(format!("Trader principal: {}", app.config.trader_principal)),
        Line::from(format!("Liquidator EVM: {}", app.config.evm_address)),
        Line::from(format!("Liquidator SOL: {}", app.config.solana_address)),
        Line::from(format!("Bridge EVM: {}", app.config.bridge_evm_address)),
        Line::from(format!("Bridge SOL: {}", app.config.bridge_solana_address)),
        Line::from(format!("Bridge ICP owner: {}", app.config.bridge_ic_owner_principal)),
        Line::from(format!("Bridge BTC: {}", app.config.bridge_btc_address)),
        Line::from(format!(
            "Execution WAL: {}",
            truncate_start(&app.config.db_path, area.width.saturating_sub(6) as usize)
        )),
        Line::from(format!(
            "Export: {}",
            truncate_start(&app.config.export_path, area.width.saturating_sub(10) as usize)
        )),
    ];

    lines.push(Line::from(""));
    lines.push(Line::from(Span::styled(
        "Opportunity filter:",
        Style::default().add_modifier(Modifier::BOLD),
    )));
    if app.config.opportunity_filter.is_empty() {
        lines.push(Line::from("  none"));
    } else {
        for principal in &app.config.opportunity_filter {
            lines.push(Line::from(format!("  - {}", principal)));
        }
    }

    let w = Paragraph::new(lines)
        .block(Block::default().borders(Borders::ALL).title("Configuration"))
        .wrap(Wrap { trim: false });
    f.render_widget(w, area);
}

/// Returns the configured share-payout setting and the linked profile, shortening the profile in a compact panel.
pub(super) fn share_payout_line(config: &ConfigSummary, max_profile_width: Option<usize>) -> Line<'static> {
    let (setting, setting_color) = if config.share_payout_enabled {
        ("enabled", Color::Green)
    } else {
        ("disabled", Color::DarkGray)
    };
    let (profile, profile_color) = match &config.share_profile {
        ShareProfileStatus::Loading => ("loading".to_string(), Color::Yellow),
        ShareProfileStatus::Available(profile) => (profile.to_text(), Color::Cyan),
        ShareProfileStatus::Missing => ("not registered".to_string(), Color::Yellow),
        ShareProfileStatus::Unavailable(_) if max_profile_width.is_some() => ("unavailable".to_string(), Color::Red),
        ShareProfileStatus::Unavailable(error) => (format!("unavailable ({error})"), Color::Red),
    };
    let profile = match max_profile_width {
        Some(width) => truncate_start(&profile, width),
        None => profile,
    };
    Line::from(vec![
        Span::styled("Shares: ", Style::default().add_modifier(Modifier::BOLD)),
        Span::styled(setting, Style::default().fg(setting_color)),
        Span::styled(" · Profile: ", Style::default().add_modifier(Modifier::BOLD)),
        Span::styled(profile, Style::default().fg(profile_color)),
    ])
}

fn truncate_start(s: &str, max: usize) -> String {
    if max <= 1 {
        return "…".to_string();
    }

    let len = s.width();
    if len <= max {
        return s.to_string();
    }

    let tail: String = s
        .chars()
        .rev()
        .take(max - 1)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("…{}", tail)
}
