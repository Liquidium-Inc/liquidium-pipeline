use ratatui::Frame;
use ratatui::layout::{Constraint, Rect};
use ratatui::style::{Color, Style};
use ratatui::widgets::{Cell, Paragraph, Row, Table, Wrap};

use super::super::app::App;
use super::super::format::format_i128_amount;

pub(super) fn draw_profits(f: &mut Frame<'_>, area: Rect, app: &App) {
    let Some(p) = &app.profits else {
        let w = Paragraph::new("No profit data yet (ensure EXPORT_PATH exists, or press 'p').")
            .block(super::panel_block("Profits"))
            .style(Style::default().fg(Color::DarkGray))
            .wrap(Wrap { trim: false });
        f.render_widget(w, area);
        return;
    };

    let title = format!("Profits (updated @ {})", p.at.format("%H:%M:%S"));

    let header = Row::new(vec![
        Cell::new("Symbol"),
        Cell::new("Count"),
        Cell::new("Realized"),
        Cell::new("Expected"),
        Cell::new("Δ"),
        Cell::new("Estimated"),
    ])
    .style(super::table_header_style());

    let rows = p.rows.iter().map(|r| {
        let delta = r.realized.saturating_sub(r.expected);
        Row::new(vec![
            Cell::new(r.symbol.clone()).style(Style::default().fg(Color::Cyan)),
            Cell::new(r.count.to_string()).style(Style::default().fg(Color::DarkGray)),
            Cell::new(format_i128_amount(r.realized, r.decimals)).style(super::profit_style(r.realized)),
            Cell::new(format_i128_amount(r.expected, r.decimals)),
            Cell::new(format_i128_amount(delta, r.decimals)).style(super::profit_style(delta)),
            Cell::new(format_i128_amount(r.estimated, r.decimals)),
        ])
    });

    let table = Table::new(
        rows,
        [
            Constraint::Length(12),
            Constraint::Length(8),
            Constraint::Fill(1),
            Constraint::Fill(1),
            Constraint::Fill(1),
            Constraint::Fill(1),
        ],
    )
    .header(header)
    .block(super::panel_block(title));

    f.render_widget(table, area);
}
