use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use candid::Principal;
use chrono::{DateTime, Local};
use ratatui::layout::{Constraint, Direction, Layout, Rect};

use super::log_sanitize::sanitize_log_line;
use super::log_source::LOG_BUFFER_MAX;
use crate::commands::liquidation_loop::LoopControl;
pub(super) use crate::commands::withdrawal::{WithdrawDestination, WithdrawSource};
use super::supply_ui::SupplyForm;
use crate::finalizers::liquidation_outcome::LiquidationOutcome;
use crate::persistance::ResultStatus;
use liquidium_pipeline_connectors::backend::cex_backend::DepositAddress;
use crate::liquidation::supply_service::{SupplyAction, SupplyOperation};
use liquidium_pipeline_core::{
    tokens::{asset_id::AssetId, chain_token_amount::ChainTokenAmount},
    types::protocol_types::LendingSupplyPool,
};

const LOG_MAX_ENTRIES: usize = LOG_BUFFER_MAX;
const MAX_LOG_LINE_CHARS: usize = 4096;

#[derive(Clone, Debug)]
pub(super) enum ShareProfileStatus {
    Loading,
    Available(Principal),
    Missing,
    Unavailable(String),
}

#[derive(Clone, Debug)]
pub(super) struct ConfigSummary {
    pub(super) ic_url: String,
    pub(super) lending_canister: String,
    pub(super) icpswap_factory: String,
    pub(super) liquidator_principal: String,
    pub(super) trader_principal: String,
    pub(super) evm_address: String,
    pub(super) solana_address: String,
    pub(super) bridge_evm_address: String,
    pub(super) bridge_solana_address: String,
    pub(super) bridge_ic_owner_principal: String,
    pub(super) bridge_btc_address: String,
    pub(super) enabled_swap_venues: String,
    pub(super) max_dex_slippage_bps: u32,
    pub(super) max_cex_slippage_bps: u32,
    pub(super) bad_debt_collateral_slippage_bps: u32,
    pub(super) buy_bad_debt: bool,
    pub(super) share_payout_enabled: bool,
    pub(super) share_profile: ShareProfileStatus,
    pub(super) low_balance_thresholds: String,
    pub(super) opportunity_filter: Vec<String>,
    pub(super) control_socket: String,
    pub(super) log_source: String,
    pub(super) db_path: String,
    pub(super) export_path: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Tab {
    Dashboard,
    Configuration,
    Balances,
    Profits,
    Executions,
    Logs,
}

impl Tab {
    pub(super) fn all() -> &'static [Tab] {
        &[
            Tab::Dashboard,
            Tab::Configuration,
            Tab::Balances,
            Tab::Profits,
            Tab::Executions,
            Tab::Logs,
        ]
    }

    pub(super) fn title(self) -> &'static str {
        match self {
            Tab::Dashboard => "Dashboard",
            Tab::Configuration => "Configuration",
            Tab::Balances => "Balances",
            Tab::Profits => "Profits",
            Tab::Executions => "Executions",
            Tab::Logs => "Logs",
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct BalanceRowData {
    pub(super) asset: AssetId,
    pub(super) main: String,
    pub(super) trader: String,
    pub(super) recovery: String,
    pub(super) bridge: String,
}

#[derive(Clone, Debug, thiserror::Error)]
pub(super) enum SupplySnapshotError {
    #[error("supply lookup timed out")]
    Timeout,
    #[error("pool discovery failed: {0}")]
    Pools(String),
    #[error("profile lookup failed: {0}")]
    Profile(String),
}

#[derive(Clone, Debug, thiserror::Error)]
pub(super) enum SupplyQueryError {
    #[error("lookup timed out")]
    Timeout,
    #[error("{0}")]
    Query(String),
}

#[derive(Clone, Debug)]
pub(super) struct SupplyBalance {
    pub(super) asset: AssetId,
    pub(super) pool: LendingSupplyPool,
    pub(super) supplied: Result<ChainTokenAmount, SupplyQueryError>,
}

#[derive(Clone, Debug)]
pub(super) struct SuppliesSnapshot {
    pub(super) profile: Option<Principal>,
    pub(super) positions: Vec<SupplyBalance>,
    pub(super) at: DateTime<Local>,
}

#[derive(Clone, Debug)]
pub(super) struct BalancesSnapshot {
    pub(super) rows: Vec<BalanceRowData>,
    pub(super) at: DateTime<Local>,
}

#[derive(Clone, Debug)]
pub(super) struct ProfitBySymbol {
    pub(super) symbol: String,
    pub(super) count: usize,
    pub(super) realized: i128,
    pub(super) expected: i128,
    pub(super) decimals: Option<u8>,
}

#[derive(Clone, Debug)]
pub(super) struct ProfitsSnapshot {
    pub(super) rows: Vec<ProfitBySymbol>,
    pub(super) at: DateTime<Local>,
}

#[derive(Clone, Debug)]
pub(super) struct ExecutionRowData {
    pub(super) liq_id: String,
    pub(super) status: ResultStatus,
    pub(super) attempt: i32,
    pub(super) error_count: i32,
    pub(super) last_error: Option<String>,
    pub(super) created_at: i64,
    pub(super) updated_at: i64,
    pub(super) meta_json: String,
}

#[derive(Clone, Debug)]
pub(super) struct ExecutionsSnapshot {
    pub(super) rows: Vec<ExecutionRowData>,
    pub(super) at: DateTime<Local>,
}

#[derive(Clone, Debug)]
pub(super) struct RecentOutcome {
    pub(super) at: DateTime<Local>,
    pub(super) outcome: LiquidationOutcome,
}

#[derive(Clone, Debug, Default)]
pub(super) struct WalCounts {
    pub(super) enqueued: i64,
    pub(super) inflight: i64,
    pub(super) succeeded: i64,
    pub(super) failed_retryable: i64,
    pub(super) failed_permanent: i64,
    pub(super) waiting_collateral: i64,
    pub(super) waiting_profit: i64,
    pub(super) operator_required: i64,
    pub(super) unresumable: i64,
    pub(super) held_as_shares: i64,
    pub(super) total: i64,
}

impl WalCounts {
    pub(super) fn from_map(map: &HashMap<ResultStatus, i64>) -> Self {
        let mut out = Self::default();
        out.enqueued = *map.get(&ResultStatus::Enqueued).unwrap_or(&0);
        out.inflight = *map.get(&ResultStatus::InFlight).unwrap_or(&0);
        out.succeeded = *map.get(&ResultStatus::Succeeded).unwrap_or(&0);
        out.failed_retryable = *map.get(&ResultStatus::FailedRetryable).unwrap_or(&0);
        out.failed_permanent = *map.get(&ResultStatus::FailedPermanent).unwrap_or(&0);
        out.waiting_collateral = *map.get(&ResultStatus::WaitingCollateral).unwrap_or(&0);
        out.waiting_profit = *map.get(&ResultStatus::WaitingProfit).unwrap_or(&0);
        out.operator_required = *map.get(&ResultStatus::OperatorRequired).unwrap_or(&0);
        out.unresumable = *map.get(&ResultStatus::Unresumable).unwrap_or(&0);
        out.held_as_shares = *map.get(&ResultStatus::HeldAsShares).unwrap_or(&0);
        out.total = out.enqueued
            + out.inflight
            + out.succeeded
            + out.failed_retryable
            + out.failed_permanent
            + out.waiting_collateral
            + out.waiting_profit
            + out.operator_required
            + out.unresumable
            + out.held_as_shares;
        out
    }
}

#[derive(Clone, Debug)]
pub(super) struct WalSnapshot {
    pub(super) counts: WalCounts,
    pub(super) at: DateTime<Local>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WithdrawField {
    Source,
    Destination,
    ManualDestination,
    Asset,
    Amount,
    Submit,
}

pub(super) struct WithdrawState {
    pub(super) field: WithdrawField,
    pub(super) source: WithdrawSource,
    pub(super) destination: WithdrawDestination,
    pub(super) manual_destination: String,
    pub(super) asset_idx: usize,
    pub(super) amount: String,

    pub(super) editing: Option<WithdrawField>,
    pub(super) edit_backup: Option<String>,
    pub(super) in_flight: bool,
    pub(super) last_result: Option<Result<String, String>>,
}

impl WithdrawState {
    fn new() -> Self {
        Self {
            field: WithdrawField::Source,
            source: WithdrawSource::Recovery,
            destination: WithdrawDestination::Main,
            manual_destination: String::new(),
            asset_idx: 0,
            amount: "all".to_string(),
            editing: None,
            edit_backup: None,
            in_flight: false,
            last_result: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BalancesPanel {
    None,
    Withdraw,
    Deposit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UiFocus {
    Tabs,
    Logs,
    ExecutionsTable,
    ExecutionsDetails,
}

#[derive(Default)]
pub(super) struct DepositState {
    /// The id of the newest lookup. A reply to an older one is stale.
    pub(super) request: u64,
    pub(super) in_flight: bool,
    pub(super) asset: Option<AssetId>,
    pub(super) network: Option<String>,
    pub(super) at: Option<DateTime<Local>>,
    pub(super) last: Option<Result<DepositAddress, String>>,
}

pub(super) struct App {
    pub(super) config: ConfigSummary,
    pub(super) bad_debt_confirmed: bool,
    pub(super) bad_debt_confirm_input: Option<String>,

    pub(super) tab: Tab,
    pub(super) ui_focus: UiFocus,
    pub(super) should_quit: bool,
    pub(super) engine: LoopControl,
    pub(super) logs: VecDeque<String>,
    pub(super) logs_scroll: u16,
    pub(super) logs_scroll_x: u16,
    pub(super) logs_follow: bool,
    pub(super) logs_g_pending: bool,
    pub(super) logs_scroll_active: bool,
    pub(super) logs_content_width: usize,
    pub(super) dashboard_logs_scroll: u16,
    pub(super) dashboard_logs_scroll_x: u16,
    pub(super) dashboard_logs_follow: bool,
    pub(super) dashboard_logs_g_pending: bool,
    pub(super) dashboard_logs_scroll_active: bool,
    pub(super) dashboard_logs_content_width: usize,
    pub(super) last_outcomes: usize,
    pub(super) last_error: Option<String>,
    pub(super) last_tick: Instant,

    pub(super) wal: Option<WalSnapshot>,
    pub(super) wal_error: Option<String>,

    pub(super) balances: Option<BalancesSnapshot>,
    pub(super) balances_error: Option<String>,
    pub(super) balances_selected: usize,
    pub(super) supplies: Option<SuppliesSnapshot>,
    pub(super) supplies_error: Option<SupplySnapshotError>,
    pub(super) supplies_loading: bool,

    pub(super) profits: Option<ProfitsSnapshot>,
    pub(super) profits_error: Option<String>,

    pub(super) executions: Option<ExecutionsSnapshot>,
    pub(super) executions_error: Option<String>,
    pub(super) executions_selected: usize,
    pub(super) executions_details_scroll: u16,
    /// Open while the operator reconciles the selected execution row.
    pub(super) reconcile: Option<super::reconcile::ReconcilePanel>,

    pub(super) recent_outcomes: VecDeque<RecentOutcome>,

    pub(super) balances_panel: BalancesPanel,
    pub(super) deposit: DepositState,
    pub(super) supply_form: Option<SupplyForm>,
    pub(super) supply_history: Vec<SupplyOperation>,
    pub(super) supply_history_error: Option<String>,

    pub(super) withdraw_assets: Vec<AssetId>,
    pub(super) withdraw: WithdrawState,
}

impl App {
    /// Opens a form using the selected asset's registered pools without changing the lending position.
    pub(super) fn open_supply_form(&mut self, action: SupplyAction) {
        let Some(row) = self
            .balances
            .as_ref()
            .and_then(|balances| balances.rows.get(self.balances_selected))
        else {
            self.push_log("pool: refresh balances and select an asset first");
            return;
        };
        let asset = row.asset.clone();
        let saved = self
            .supply_history_for_asset(&asset)
            .find(|operation| operation.active() && self.supply_context_matches(operation))
            .cloned();
        if let Some(operation) = saved {
            // Restores an active journal entry before creating a request with a fresh id.
            self.supply_form = Some(SupplyForm::resume(asset, operation));
            self.balances_panel = BalancesPanel::None;
            return;
        }
        let Some(supplies) = &self.supplies else {
            self.push_log("pool: wait for registered pools to load");
            return;
        };
        let pools = supplies
            .positions
            .iter()
            .filter(|position| position.asset == asset && !position.pool.frozen)
            .map(|position| position.pool.principal)
            .collect::<Vec<_>>();
        if pools.is_empty() {
            self.push_log("pool: no active registered pool for the selected asset");
            return;
        }
        // Captures only this asset's pools so later refreshes cannot change the form's destination.
        self.supply_form = Some(SupplyForm::new(asset, pools, action));
        self.balances_panel = BalancesPanel::None;
    }

    /// Returns history for the selected token, including saved operations whose pool is no longer discoverable.
    pub(super) fn supply_history_for_asset<'a>(
        &'a self,
        asset: &'a AssetId,
    ) -> impl Iterator<Item = &'a SupplyOperation> {
        self.supply_history.iter().filter(move |operation| {
            operation.token.as_ref().is_some_and(|token| token.asset_id() == *asset)
                || self.supplies.as_ref().is_some_and(|snapshot| {
                    snapshot
                        .positions
                        .iter()
                        .any(|position| position.asset == *asset && position.pool.principal == operation.request.pool)
                })
        })
    }

    /// Returns true only for this Main account, lending canister, and IC endpoint.
    pub(super) fn supply_context_matches(&self, operation: &SupplyOperation) -> bool {
        operation.owner.to_text() == self.config.liquidator_principal
            && operation.lending_canister.to_text() == self.config.lending_canister
            && operation.ic_url == self.config.ic_url
    }

    /// Keeps the last successful journal history when a read-only refresh fails.
    pub(super) fn apply_supply_history(&mut self, result: Result<Vec<SupplyOperation>, String>) {
        match result {
            Ok(operations) => {
                self.supply_history = operations;
                self.supply_history_error = None;
            }
            Err(error) => self.supply_history_error = Some(error),
        }
    }

    /// Keeps the last successful supply snapshot when a refresh fails.
    pub(super) fn apply_supplies(&mut self, result: Result<SuppliesSnapshot, SupplySnapshotError>) {
        self.supplies_loading = false;
        match result {
            Ok(snapshot) => {
                self.supplies = Some(snapshot);
                self.supplies_error = None;
            }
            Err(error) => self.supplies_error = Some(error),
        }
    }

    pub(super) fn new(withdraw_assets: Vec<AssetId>, config: ConfigSummary) -> Self {
        Self {
            bad_debt_confirmed: !config.buy_bad_debt,
            bad_debt_confirm_input: None,
            config,

            tab: Tab::Dashboard,
            ui_focus: UiFocus::Tabs,
            should_quit: false,
            engine: LoopControl::Paused,
            logs: VecDeque::with_capacity(LOG_MAX_ENTRIES),
            logs_scroll: 0,
            logs_scroll_x: 0,
            logs_follow: true,
            logs_g_pending: false,
            logs_scroll_active: false,
            logs_content_width: 1,
            dashboard_logs_scroll: 0,
            dashboard_logs_scroll_x: 0,
            dashboard_logs_follow: true,
            dashboard_logs_g_pending: false,
            dashboard_logs_scroll_active: false,
            dashboard_logs_content_width: 1,
            last_outcomes: 0,
            last_error: None,
            last_tick: Instant::now(),

            wal: None,
            wal_error: None,

            balances: None,
            balances_error: None,
            balances_selected: 0,
            supplies: None,
            supplies_error: None,
            supplies_loading: false,

            profits: None,
            profits_error: None,

            executions: None,
            executions_error: None,
            executions_selected: 0,
            executions_details_scroll: 0,
            reconcile: None,

            recent_outcomes: VecDeque::with_capacity(200),

            balances_panel: BalancesPanel::None,
            deposit: DepositState::default(),
            supply_form: None,
            supply_history: Vec::new(),
            supply_history_error: None,

            withdraw_assets,
            withdraw: WithdrawState::new(),
        }
    }

    /// The execution row the table selects, or the first row.
    pub(super) fn selected_execution(&self) -> Option<&ExecutionRowData> {
        let rows = &self.executions.as_ref()?.rows;
        rows.get(self.executions_selected).or_else(|| rows.first())
    }

    /// Replaces the execution rows. The selection follows its row, so a new row
    /// above it cannot put another row under the cursor.
    pub(super) fn set_executions(&mut self, snapshot: ExecutionsSnapshot) {
        let selected = self.selected_execution().map(|row| row.liq_id.clone());
        let last = snapshot.rows.len().saturating_sub(1);
        self.executions_selected = selected
            .and_then(|liq_id| snapshot.rows.iter().position(|row| row.liq_id == liq_id))
            .unwrap_or(self.executions_selected.min(last));
        self.executions = Some(snapshot);
        self.executions_error = None;
    }

    pub(super) fn push_log(&mut self, line: impl Into<String>) {
        self.append_logs(vec![line.into()]);
    }

    pub(super) fn append_logs(&mut self, lines: Vec<String>) {
        let bump_logs_scroll = self.logs_scroll_active && !self.logs_follow;
        let bump_dashboard_scroll = self.dashboard_logs_scroll_active && !self.dashboard_logs_follow;
        for line in lines {
            for part in Self::normalize_log_fragments(&line) {
                self.append_log_entry(part, bump_logs_scroll, bump_dashboard_scroll);
            }
        }
    }

    pub(super) fn prepend_logs(&mut self, lines: Vec<String>) {
        let bump_logs_scroll = self.logs_scroll_active && !self.logs_follow;
        let bump_dashboard_scroll = self.dashboard_logs_scroll_active && !self.dashboard_logs_follow;
        let mut normalized = Vec::new();
        for line in lines {
            normalized.extend(Self::normalize_log_fragments(&line));
        }

        for part in normalized.into_iter().rev() {
            if self.logs.len() >= LOG_MAX_ENTRIES {
                self.logs.pop_back();
            }
            self.logs.push_front(part.clone());
            if bump_logs_scroll {
                let rows = super::views::logs::wrapped_row_count_for_entry(&part, self.logs_content_width)
                    .min(usize::from(u16::MAX)) as u16;
                self.logs_scroll = self.logs_scroll.saturating_add(rows);
            }
            if bump_dashboard_scroll {
                let rows = super::views::logs::wrapped_row_count_for_entry(&part, self.dashboard_logs_content_width)
                    .min(usize::from(u16::MAX)) as u16;
                self.dashboard_logs_scroll = self.dashboard_logs_scroll.saturating_add(rows);
            }
        }
    }

    fn append_log_entry(&mut self, part: String, bump_logs_scroll: bool, bump_dashboard_scroll: bool) {
        if self.logs.len() >= LOG_MAX_ENTRIES {
            if let Some(removed) = self.logs.pop_front() {
                let removed_logs_rows =
                    super::views::logs::wrapped_row_count_for_entry(&removed, self.logs_content_width)
                        .min(usize::from(u16::MAX)) as u16;

                let removed_dashboard_rows =
                    super::views::logs::wrapped_row_count_for_entry(&removed, self.dashboard_logs_content_width)
                        .min(usize::from(u16::MAX)) as u16;

                self.logs_scroll = self.logs_scroll.saturating_sub(removed_logs_rows);
                self.dashboard_logs_scroll = self.dashboard_logs_scroll.saturating_sub(removed_dashboard_rows);
            }
        }
        self.logs.push_back(part.clone());
        if bump_logs_scroll {
            let rows = super::views::logs::wrapped_row_count_for_entry(&part, self.logs_content_width)
                .min(usize::from(u16::MAX)) as u16;
            self.logs_scroll = self.logs_scroll.saturating_add(rows);
        }
        if bump_dashboard_scroll {
            let rows = super::views::logs::wrapped_row_count_for_entry(&part, self.dashboard_logs_content_width)
                .min(usize::from(u16::MAX)) as u16;
            self.dashboard_logs_scroll = self.dashboard_logs_scroll.saturating_add(rows);
        }
    }

    fn normalize_log_fragments(line: &str) -> Vec<String> {
        let mut out = Vec::new();
        for part in line.split(['\n', '\r']) {
            let sanitized = sanitize_log_line(part);
            let trimmed = sanitized.trim_end();
            if trimmed.is_empty() {
                continue;
            }
            let normalized = if trimmed.chars().count() > MAX_LOG_LINE_CHARS {
                trimmed.chars().take(MAX_LOG_LINE_CHARS).collect::<String>()
            } else {
                trimmed.to_string()
            };
            out.push(normalized);
        }
        out
    }

    pub(super) fn update_log_viewport_widths(&mut self, area: Rect) {
        let chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Length(1), Constraint::Length(3), Constraint::Min(0)])
            .split(area);
        let body = chunks[2];
        self.logs_content_width = body.width.saturating_sub(2) as usize;

        let dashboard_chunks = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Percentage(65), Constraint::Percentage(35)])
            .split(body);
        let dashboard_top = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(67), Constraint::Percentage(33)])
            .split(dashboard_chunks[0]);
        self.dashboard_logs_content_width = dashboard_top[0].width.saturating_sub(2) as usize;
    }

    pub(super) fn next_tab(&mut self) {
        let tabs = Tab::all();
        let idx = tabs.iter().position(|t| *t == self.tab).unwrap_or(0);
        self.tab = tabs[(idx + 1) % tabs.len()];
        self.ui_focus = UiFocus::Tabs;
        self.logs_scroll_active = false;
        self.dashboard_logs_scroll_active = false;
        self.logs_g_pending = false;
        self.dashboard_logs_g_pending = false;
        self.logs_follow = true;
        self.dashboard_logs_follow = true;
        self.logs_scroll = 0;
        self.dashboard_logs_scroll = 0;
        self.executions_details_scroll = 0;
    }

    pub(super) fn prev_tab(&mut self) {
        let tabs = Tab::all();
        let idx = tabs.iter().position(|t| *t == self.tab).unwrap_or(0);
        self.tab = tabs[(idx + tabs.len() - 1) % tabs.len()];
        self.ui_focus = UiFocus::Tabs;
        self.logs_scroll_active = false;
        self.dashboard_logs_scroll_active = false;
        self.logs_g_pending = false;
        self.dashboard_logs_g_pending = false;
        self.logs_follow = true;
        self.dashboard_logs_follow = true;
        self.logs_scroll = 0;
        self.dashboard_logs_scroll = 0;
        self.executions_details_scroll = 0;
    }
}

/// An `App` with a fixed config, for tests.
#[cfg(test)]
pub(super) fn test_app() -> App {
    let config = ConfigSummary {
        ic_url: "https://ic0.app".to_string(),
        lending_canister: "nja4y-2yaaa-aaaae-qddxa-cai".to_string(),
        icpswap_factory: "4mmnk-kiaaa-aaaag-qbllq-cai".to_string(),
        liquidator_principal: "aaaaa-aa".to_string(),
        trader_principal: "bbbbb-bb".to_string(),
        evm_address: "0x0".to_string(),
        solana_address: "So11111111111111111111111111111111111111112".to_string(),
        bridge_evm_address: "0xbridge".to_string(),
        bridge_solana_address: "So11111111111111111111111111111111111111112".to_string(),
        bridge_ic_owner_principal: "ccccc-cc".to_string(),
        bridge_btc_address: "bc1qbridge".to_string(),
        enabled_swap_venues: "icpswap,mexc".to_string(),
        max_dex_slippage_bps: 500,
        max_cex_slippage_bps: 200,
        bad_debt_collateral_slippage_bps: 500,
        buy_bad_debt: false,
        share_payout_enabled: true,
        share_profile: ShareProfileStatus::Loading,
        low_balance_thresholds: String::new(),
        opportunity_filter: vec![],
        control_socket: "/tmp/liquidator/ctl.sock".to_string(),
        log_source: "Log source file: /tmp/liquidator/liquidator.log".to_string(),
        db_path: "./wal.db".to_string(),
        export_path: "executions.csv".to_string(),
    };
    App::new(vec![], config)
}

#[cfg(test)]
mod tests {
    use liquidium_pipeline_connectors::backend::cex_backend::DepositAddress;

    use super::WalCounts;
    use crate::persistance::ResultStatus;
    use crate::tui::withdraw::apply_deposit_reply;
    use std::collections::HashMap;

    #[test]
    fn wal_counts_include_unresumable_rows() {
        let counts = WalCounts::from_map(&HashMap::from([
            (ResultStatus::Succeeded, 2),
            (ResultStatus::Unresumable, 1),
        ]));

        assert_eq!(counts.unresumable, 1);
        assert_eq!(counts.total, 3);
    }

    /// Review finding 33: a new row above the selection put another row under
    /// the cursor, and `o` opened that row.
    #[test]
    fn the_selection_follows_its_row_when_the_list_changes() {
        let row = |liq_id: &str| super::ExecutionRowData {
            liq_id: liq_id.to_string(),
            status: ResultStatus::OperatorRequired,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: 0,
            updated_at: 0,
            meta_json: String::new(),
        };
        let snapshot = |ids: &[&str]| super::ExecutionsSnapshot {
            rows: ids.iter().map(|id| row(id)).collect(),
            at: chrono::Local::now(),
        };
        let mut app = super::test_app();
        app.set_executions(snapshot(&["p0", "p1"]));
        app.executions_selected = 1;

        app.set_executions(snapshot(&["new", "p0", "p1"]));
        assert_eq!(app.selected_execution().map(|row| row.liq_id.as_str()), Some("p1"));

        // A row that left the list keeps the old position, inside the new list.
        app.set_executions(snapshot(&["new"]));
        assert_eq!(app.executions_selected, 0);
    }

    #[test]
    fn push_log_sanitizes_and_splits_lines() {
        let mut app = super::test_app();
        app.push_log("\x1b[32mINFO\x1b[0m hello\tworld\r\nnext\x07 line");
        assert_eq!(app.logs.len(), 2);
        assert_eq!(app.logs[0], "INFO hello world");
        assert_eq!(app.logs[1], "next line");
    }

    #[test]
    fn push_log_clamps_very_long_lines() {
        let mut app = super::test_app();
        let huge = format!("INFO {}", "x".repeat(6000));
        app.push_log(huge);
        assert_eq!(app.logs.len(), 1);
        assert_eq!(app.logs[0].chars().count(), 4096);
    }

    #[test]
    fn append_logs_preserves_anchor_in_scroll_mode() {
        let mut app = super::test_app();
        app.logs_content_width = 120;
        app.logs_scroll_active = true;
        app.logs_follow = false;
        app.logs_scroll = 3;
        app.logs.push_back("INFO existing".to_string());

        app.append_logs(vec!["INFO appended".to_string()]);

        assert_eq!(app.logs_scroll, 4);
        assert_eq!(app.logs.back().expect("last"), "INFO appended");
    }

    #[test]
    fn prepend_logs_preserves_anchor_and_order() {
        let mut app = super::test_app();
        app.logs_content_width = 120;
        app.logs_scroll_active = true;
        app.logs_follow = false;
        app.logs_scroll = 2;
        app.logs.push_back("INFO current".to_string());

        app.prepend_logs(vec!["INFO older-1".to_string(), "INFO older-2".to_string()]);

        assert_eq!(app.logs_scroll, 4);
        assert_eq!(app.logs[0], "INFO older-1");
        assert_eq!(app.logs[1], "INFO older-2");
    }

    #[test]
    fn append_logs_eviction_keeps_scroll_offsets_stable() {
        let mut app = super::test_app();
        app.logs_content_width = 8;
        app.dashboard_logs_content_width = 8;
        app.logs_scroll_active = true;
        app.logs_follow = false;
        app.dashboard_logs_scroll_active = true;
        app.dashboard_logs_follow = false;
        app.logs_scroll = 5;
        app.dashboard_logs_scroll = 7;

        for _ in 0..super::LOG_MAX_ENTRIES {
            app.logs.push_back("oldline".to_string());
        }

        app.append_logs(vec!["newline".to_string()]);

        assert_eq!(app.logs_scroll, 5);
        assert_eq!(app.dashboard_logs_scroll, 7);
        assert_eq!(app.logs.back().expect("last"), "newline");
    }

    fn address(asset: &str) -> DepositAddress {
        DepositAddress {
            asset: asset.to_string(),
            network: "ETH".to_string(),
            address: format!("{asset}-address"),
            tag: None,
        }
    }

    #[test]
    fn a_deposit_reply_shows_only_for_the_newest_lookup() {
        // Lookup 1 asked for USDC and lookup 2 for ETH; the replies come in either order.
        for late_first in [true, false] {
            let mut app = super::test_app();
            app.deposit.request = 2;
            app.deposit.in_flight = true;
            let replies = [(1, address("USDC")), (2, address("ETH"))];
            let order: Vec<_> = if late_first {
                replies.into_iter().collect()
            } else {
                replies.into_iter().rev().collect()
            };
            for (request, reply) in order {
                apply_deposit_reply(&mut app, request, Ok(reply));
            }

            assert!(!app.deposit.in_flight);
            let shown = app.deposit.last.as_ref().expect("reply").as_ref().expect("address");
            assert_eq!(shown.asset, "ETH", "late_first {late_first}");
        }
    }

    #[test]
    fn a_stale_deposit_reply_leaves_the_newest_lookup_waiting() {
        let mut app = super::test_app();
        app.deposit.request = 2;
        app.deposit.in_flight = true;

        apply_deposit_reply(&mut app, 1, Ok(address("USDC")));

        assert!(app.deposit.in_flight);
        assert!(app.deposit.last.is_none());
    }
}
