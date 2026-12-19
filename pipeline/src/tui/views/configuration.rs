use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Paragraph, Wrap};
use unicode_width::UnicodeWidthStr;

use super::super::app::{App, ConfigSummary, ShareProfileStatus};

pub(super) fn draw_configuration(f: &mut Frame<'_>, area: Rect, app: &App) {
    let config = &app.config;
    let mut monitoring = vec![
        configuration_field(
            "Low balances",
            if config.low_balance_thresholds.trim().is_empty() {
                "Token defaults".to_string()
            } else {
                config.low_balance_thresholds.clone()
            },
        ),
        Line::from(Span::styled(
            "Token units · omitted symbols use defaults",
            Style::default().fg(Color::DarkGray),
        )),
        Line::from(Span::styled(
            "Alerts require SLACK_WEBHOOK_URL",
            Style::default().fg(Color::DarkGray),
        )),
        Line::from(""),
        configuration_field(
            "Opportunity filter",
            if config.opportunity_filter.is_empty() {
                "None"
            } else {
                "Configured"
            },
        ),
    ];
    monitoring.extend(config.opportunity_filter.iter().cloned().map(Line::from));
    let sections = [
        (" Trading ", trading_lines(config, None)),
        (
            " Network ",
            vec![
                configuration_field("IC endpoint", config.ic_url.clone()),
                configuration_field("Lending canister", config.lending_canister.clone()),
                configuration_field("ICPSwap factory", config.icpswap_factory.clone()),
            ],
        ),
        (
            " Wallet accounts ",
            vec![
                configuration_field("Liquidator ICP", config.liquidator_principal.clone()),
                configuration_field("Resupply ICP", config.resupply_principal.clone()),
                configuration_field("Trader ICP", config.trader_principal.clone()),
                configuration_field("Liquidator EVM", config.evm_address.clone()),
                configuration_field("Liquidator Solana", config.solana_address.clone()),
            ],
        ),
        (
            " Bridge accounts ",
            vec![
                configuration_field("EVM", config.bridge_evm_address.clone()),
                configuration_field("Solana", config.bridge_solana_address.clone()),
                configuration_field("ICP owner", config.bridge_ic_owner_principal.clone()),
                configuration_field("Bitcoin", config.bridge_btc_address.clone()),
            ],
        ),
        (
            " Runtime & storage ",
            vec![
                configuration_field("Control socket", config.control_socket.clone()),
                Line::from(config.log_source.clone()),
                configuration_field("Execution WAL", config.db_path.clone()),
                configuration_field("Export", config.export_path.clone()),
            ],
        ),
        (" Monitoring & filters ", monitoring),
    ];
    let columns = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);
    // Gives each row room for its wrapped values before sharing any remaining height.
    let heights: Vec<u16> = sections
        .chunks(2)
        .map(|row| {
            row.iter()
                .zip(columns.iter())
                .map(|((_, lines), column)| {
                    let width = usize::from(column.width.saturating_sub(2)).max(1);
                    lines
                        .iter()
                        .map(|line| line.width().max(1).div_ceil(width))
                        .sum::<usize>() as u16
                        + 2
                })
                .max()
                .unwrap_or(0)
        })
        .collect();
    let total = heights.iter().map(|height| u32::from(*height)).sum::<u32>().max(1);
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints(
            heights
                .iter()
                .map(|height| Constraint::Ratio(u32::from(*height), total))
                .collect::<Vec<_>>(),
        )
        .split(area);
    for (row, entries) in rows.iter().zip(sections.chunks(2)) {
        let columns = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
            .split(*row);
        for (column, (title, lines)) in columns.iter().zip(entries) {
            f.render_widget(
                Paragraph::new(lines.clone())
                    .block(super::panel_block(*title))
                    .wrap(Wrap { trim: false }),
                *column,
            );
        }
    }
}

/// Aligns a muted field label with its full value, including addresses and paths.
pub(super) fn configuration_field(label: &str, value: impl Into<String>) -> Line<'static> {
    Line::from(vec![
        Span::styled(format!("{label:<18}"), Style::default().fg(Color::DarkGray)),
        Span::raw(value.into()),
    ])
}

/// Returns trading limits and colored settings for both configuration views.
pub(super) fn trading_lines(config: &ConfigSummary, max_profile_width: Option<usize>) -> Vec<Line<'static>> {
    vec![
        configuration_field("Venues", config.enabled_swap_venues.clone()),
        configuration_field("DEX slippage", format!("{} bps", config.max_dex_slippage_bps)),
        configuration_field("CEX slippage", format!("{} bps", config.max_cex_slippage_bps)),
        configuration_field(
            "Bad debt slippage",
            format!("{} bps", config.bad_debt_collateral_slippage_bps),
        ),
        Line::from(vec![
            Span::styled(format!("{:<18}", "Buy bad debt"), Style::default().fg(Color::DarkGray)),
            Span::styled(
                if config.buy_bad_debt { "enabled" } else { "disabled" },
                Style::default()
                    .fg(if config.buy_bad_debt { Color::Red } else { Color::Green })
                    .add_modifier(Modifier::BOLD),
            ),
        ]),
        share_payout_line(config, max_profile_width),
    ]
}

/// The least width that a shortened profile principal keeps, so a narrow panel still shows a part of it.
const MIN_PROFILE_WIDTH: usize = 12;

/// Returns the configured share-payout setting and the linked profile, shortening the profile in a compact panel.
/// Only a principal is shortened, to at least `MIN_PROFILE_WIDTH`; the status words stay whole and the panel wraps them.
pub(super) fn share_payout_line(config: &ConfigSummary, max_profile_width: Option<usize>) -> Line<'static> {
    let (setting, setting_color) = if config.share_payout_enabled {
        ("enabled", Color::Green)
    } else {
        ("disabled", Color::DarkGray)
    };
    let (profile, profile_color) = match &config.share_profile {
        ShareProfileStatus::Loading => ("loading".to_string(), Color::Yellow),
        ShareProfileStatus::Available(profile) => {
            let text = profile.to_text();
            let text = match max_profile_width {
                Some(width) => truncate_start(&text, width.max(MIN_PROFILE_WIDTH)),
                None => text,
            };
            (text, Color::Cyan)
        }
        ShareProfileStatus::Missing => ("not registered".to_string(), Color::Yellow),
        ShareProfileStatus::Unavailable(_) if max_profile_width.is_some() => ("unavailable".to_string(), Color::Red),
        ShareProfileStatus::Unavailable(error) => (format!("unavailable ({error})"), Color::Red),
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

#[cfg(test)]
mod tests {
    use candid::Principal;

    use super::{MIN_PROFILE_WIDTH, share_payout_line};
    use crate::tui::app::{ShareProfileStatus, test_app};

    /// Returns the profile part of the share line for this status, in a panel with no room for it.
    fn profile_in_narrow_panel(status: ShareProfileStatus) -> String {
        let mut config = test_app().config;
        config.share_profile = status;
        let line = share_payout_line(&config, Some(0));
        line.spans.last().expect("profile span").content.to_string()
    }

    #[test]
    fn a_narrow_panel_keeps_the_status_words_whole() {
        assert_eq!(profile_in_narrow_panel(ShareProfileStatus::Loading), "loading");
        assert_eq!(profile_in_narrow_panel(ShareProfileStatus::Missing), "not registered");
        assert_eq!(
            profile_in_narrow_panel(ShareProfileStatus::Unavailable("timeout".to_string())),
            "unavailable"
        );
    }

    #[test]
    fn a_narrow_panel_keeps_the_end_of_the_principal() {
        let profile = Principal::from_slice(&[7; 10]);
        let text = profile.to_text();

        let shown = profile_in_narrow_panel(ShareProfileStatus::Available(profile));

        assert_eq!(shown, format!("…{}", &text[text.len() - (MIN_PROFILE_WIDTH - 1)..]));
    }

    #[test]
    fn grouped_configuration_keeps_runtime_paths_and_filters_visible() {
        let mut app = test_app();
        app.config.opportunity_filter = vec!["filter-canister".into()];
        app.config.low_balance_thresholds = "ckETH=0.01,ETH=0.02".into();
        let mut terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(160, 45)).unwrap();
        terminal.draw(|frame| super::draw_configuration(frame, frame.size(), &app)).unwrap();
        let text: String = terminal.backend().buffer().content.iter().map(|cell| cell.symbol()).collect();
        for title in ["Trading", "Network", "Wallet accounts", "Bridge accounts", "Runtime & storage", "Monitoring & filters"] {
            assert!(text.contains(title), "missing section: {title}");
        }
        for value in [&app.config.db_path, &app.config.export_path, &app.config.control_socket, &app.config.low_balance_thresholds, &app.config.opportunity_filter[0]] {
            assert!(text.contains(value), "missing configuration value: {value}");
        }
    }
}
