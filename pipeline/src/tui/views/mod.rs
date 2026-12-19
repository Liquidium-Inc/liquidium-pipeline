use ratatui::{
    style::{Color, Modifier, Style},
    text::Line,
    widgets::{Block, Borders},
};

mod balances;
mod configuration;
mod dashboard;
mod executions;
mod frame;
pub(super) mod logs;
mod profits;

pub(super) use frame::draw_ui;

/// Returns a panel with a cyan heading and a muted border.
fn panel_block<'a>(title: impl Into<Line<'a>>) -> Block<'a> {
    Block::default()
        .borders(Borders::ALL)
        .title(title.into().style(table_header_style()))
        .border_style(Style::default().fg(Color::DarkGray))
}

/// Returns the shared style for table headings.
fn table_header_style() -> Style {
    Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)
}

/// Highlights a selected row while preserving each cell's status color.
fn selection_style() -> Style {
    Style::default().bg(Color::Rgb(24, 40, 48)).add_modifier(Modifier::BOLD)
}

/// Colors positive amounts green and negative amounts red, leaving zero muted.
fn profit_style(amount: i128) -> Style {
    Style::default().fg(match amount.cmp(&0) {
        std::cmp::Ordering::Greater => Color::Green,
        std::cmp::Ordering::Less => Color::Red,
        std::cmp::Ordering::Equal => Color::DarkGray,
    })
}
