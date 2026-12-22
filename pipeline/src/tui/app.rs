use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use candid::Principal;
use chrono::{DateTime, Local};
use icrc_ledger_types::icrc1::account::Account;
use ratatui::layout::{Constraint, Direction, Layout, Rect};

use super::log_sanitize::sanitize_log_line;
use super::log_source::LOG_BUFFER_MAX;
use crate::commands::liquidation_loop::LoopControl;
use crate::finalizers::liquidation_outcome::LiquidationOutcome;
use crate::persistance::ResultStatus;
use liquidium_pipeline_connectors::backend::cex_backend::DepositAddress;
use crate::liquidation::supply_service::{
    SupplyAction, SupplyError, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet,
};
use liquidium_pipeline_core::{
    tokens::{asset_id::AssetId, chain_token_amount::ChainTokenAmount},
    types::protocol_types::LendingSupplyPool,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WithdrawSource {
    Main,
    Trader,
    Recovery,
    Bridge,
    Supplied(Principal),
}

impl WithdrawSource {
    pub(super) fn wallet(self) -> Option<crate::commands::withdrawal::WithdrawSource> {
        use crate::commands::withdrawal::WithdrawSource as Wallet;
        match self {
            Self::Main => Some(Wallet::Main),
            Self::Trader => Some(Wallet::Trader),
            Self::Recovery => Some(Wallet::Recovery),
            Self::Bridge => Some(Wallet::Bridge),
            Self::Supplied(_) => None,
        }
    }

    pub(super) fn supply_wallet(self) -> Option<SupplyWallet> {
        match self {
            Self::Main => Some(SupplyWallet::Main),
            Self::Trader => Some(SupplyWallet::Trader),
            Self::Recovery => Some(SupplyWallet::Recovery),
            Self::Bridge => Some(SupplyWallet::Bridge),
            Self::Supplied(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WithdrawDestination {
    Main,
    Resupply,
    Trader,
    Recovery,
    Bridge,
    Manual,
    Supplied(Principal),
}

impl WithdrawDestination {
    pub(super) fn wallet(self) -> Option<crate::commands::withdrawal::WithdrawDestination> {
        use crate::commands::withdrawal::WithdrawDestination as Wallet;
        match self {
            Self::Main => Some(Wallet::Main),
            Self::Trader => Some(Wallet::Trader),
            Self::Recovery => Some(Wallet::Recovery),
            Self::Bridge => Some(Wallet::Bridge),
            Self::Resupply => Some(Wallet::Resupply),
            Self::Manual => Some(Wallet::Manual),
            Self::Supplied(_) => None,
        }
    }
}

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
    pub(super) resupply_principal: String,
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
    pub(super) supply_backend: crate::control_plane::SupplyBackend,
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
    pub(super) funding: Option<String>,
    pub(super) trader: String,
    pub(super) recovery: String,
    pub(super) bridge: String,
}

pub(super) use crate::liquidation::supply_adapter::{
    SupplyAccountError as SupplySnapshotError, SupplyQueryError,
};

#[derive(Clone, Debug)]
pub(super) enum SupplyDepositAddress {
    Available(Account),
    ProfileMissing,
    Failed(SupplyQueryError),
}

#[derive(Clone, Debug)]
pub(super) struct SupplyBalance {
    pub(super) asset: AssetId,
    pub(super) pool: LendingSupplyPool,
    pub(super) supplied: Result<ChainTokenAmount, SupplyQueryError>,
    pub(super) deposit_address: SupplyDepositAddress,
    pub(super) claims: Option<String>,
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
    pub(super) estimated: i128,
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
    pub(super) supply_result: Option<Result<SupplyOperation, SupplyError>>,
    pub(super) supply_request: Option<SupplyRequest>,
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
            supply_result: None,
            supply_request: None,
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

struct PendingSupply {
    request: SupplyRequest,
    uncertain: bool,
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
    pub(super) address_scroll: std::cell::Cell<u16>,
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
    pub(super) supply_history: Vec<SupplyOperation>,
    pub(super) supply_history_error: Option<String>,
    supply_requests: Vec<PendingSupply>,
    last_supply_reply: Option<Instant>,

    pub(super) withdraw_assets: Vec<AssetId>,
    pub(super) withdraw: WithdrawState,
}

impl App {
    /// Returns this account's pending operation for the selected pool and network.
    pub(super) fn active_supply_operation(&self, pool: Principal) -> Option<&SupplyOperation> {
        self.supply_operations_for_pool(pool)
            .find(|operation| operation.active())
    }

    pub(super) fn supply_operations_for_pool(&self, pool: Principal) -> impl Iterator<Item = &SupplyOperation> {
        self.supply_history.iter().filter(move |operation| {
            operation.request.pool == pool
                && operation.owner.to_text() == self.config.liquidator_principal
                && operation.lending_canister.to_text() == self.config.lending_canister
                && operation.ic_url.trim_end_matches('/') == self.config.ic_url.trim_end_matches('/')
        })
    }

    /// Reuses a pending request for the same pool and refuses a different intent until it is resolved.
    pub(super) fn supply_request(
        &mut self,
        pool: Principal,
        action: SupplyAction,
        amount: String,
    ) -> Result<SupplyRequest, SupplyError> {
        // Keeps an unchanged form tied to its withdrawal even after acceptance.
        if let Some(previous) = &self.withdraw.supply_request
            && previous.pool == pool
            && previous.action == action
            && previous.amount == amount
            && self
                .supply_operations_for_pool(pool)
                .chain(
                    self.withdraw
                        .supply_result
                        .as_ref()
                        .and_then(|result| result.as_ref().ok()),
                )
                .any(|operation| {
                    operation.request == *previous
                        && (operation.active() || matches!(operation.phase, SupplyPhase::Accepted { .. }))
                })
        {
            return Ok(previous.clone());
        }
        let saved = self
            .supply_requests
            .iter()
            .map(|pending| &pending.request)
            .find(|request| request.pool == pool)
            .or_else(|| {
                self.supply_operations_for_pool(pool)
                    .find(|operation| operation.reserves_pool())
                    .map(|operation| &operation.request)
            });
        if let Some(saved) = saved {
            return if saved.action == action && saved.amount == amount {
                Ok(saved.clone())
            } else {
                Err(SupplyError::Busy)
            };
        }
        let request = SupplyRequest {
            id: uuid::Uuid::new_v4().to_string(),
            pool,
            action,
            amount,
        };
        self.supply_requests.push(PendingSupply {
            request: request.clone(),
            uncertain: false,
        });
        Ok(request)
    }

    /// Reuses a cached acceptance so an unchanged form never resubmits a completed debit.
    pub(super) fn begin_supply_submission(&mut self, request: &SupplyRequest) -> bool {
        if let Some(Ok(operation)) = &self.withdraw.supply_result
            && operation.request == *request
            && matches!(operation.phase, SupplyPhase::Accepted { .. })
        {
            self.push_log("Withdrawal already accepted. Reopen the form for a new request.");
            return false;
        }
        self.withdraw.in_flight = true;
        self.withdraw.supply_request = Some(request.clone());
        true
    }

    /// Applies a matching reply without replacing the original request after an unconfirmed send.
    pub(super) fn apply_supply_reply(&mut self, id: &str, reply: Result<SupplyOperation, SupplyError>) {
        let pending = self.supply_requests.iter_mut().find(|saved| saved.request.id == id);
        let expected = pending.as_ref().map(|saved| &saved.request).or_else(|| {
            self.supply_history
                .iter()
                .find(|operation| operation.request.id == id)
                .map(|op| &op.request)
        });
        let Some(expected) = expected else { return };
        let reply = match reply {
            Ok(operation) if operation.request != *expected => Err(SupplyError::Unavailable(
                "reply does not match the submitted request".into(),
            )),
            reply => reply,
        };
        self.last_supply_reply = Some(Instant::now());
        let forget_request = match &reply {
            Ok(operation) => {
                self.supply_history.retain(|saved| saved.request.id != id);
                self.supply_history.insert(0, operation.clone());
                !operation.reserves_pool()
            }
            Err(SupplyError::Invalid(_)) => true,
            Err(SupplyError::Busy | SupplyError::AtCapacity) => pending.is_some_and(|saved| !saved.uncertain),
            Err(_) => {
                if let Some(saved) = pending {
                    saved.uncertain = true;
                }
                false
            }
        };
        if forget_request {
            self.supply_requests.retain(|saved| saved.request.id != id);
        }
        self.withdraw.in_flight = false;
        self.withdraw.supply_result = Some(reply);
    }

    /// Keeps the original ID visible when a retry cannot confirm a timed-out submission.
    pub(super) fn supply_request_uncertain(&self, id: &str) -> bool {
        self.supply_requests
            .iter()
            .any(|saved| saved.uncertain && saved.request.id == id)
    }

    /// Tracks pending submissions outside the recent history window.
    pub(super) fn tracked_supply_ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self
            .supply_requests
            .iter()
            .map(|saved| saved.request.id.clone())
            .chain(
                self.supply_history
                    .iter()
                    .filter(|operation| operation.active())
                    .map(|operation| operation.request.id.clone()),
            )
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Keeps cached status on failure and ignores history reads started before a newer command reply.
    pub(super) fn apply_supply_history(&mut self, started_at: Instant, result: Result<Vec<SupplyOperation>, String>) {
        let operations = match result {
            Ok(operations) => operations,
            Err(error) => {
                self.supply_history_error = Some(error);
                return;
            }
        };
        if self.last_supply_reply.is_some_and(|reply| started_at <= reply) {
            return;
        }
        if let Some(request) = &self.withdraw.supply_request {
            if let Some(saved) = operations.iter().find(|op| op.request == *request) {
                self.withdraw.supply_result = Some(Ok(saved.clone()));
            }
        }
        self.supply_requests.retain(|saved| {
            !operations
                .iter()
                .any(|op| op.request.id == saved.request.id && !op.reserves_pool())
        });
        self.supply_history = operations;
        self.supply_history_error = None;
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
            address_scroll: Default::default(),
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
            supply_history: Vec::new(),
            supply_history_error: None,
            supply_requests: Vec::new(),
            last_supply_reply: None,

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
        resupply_principal: "resupply".into(),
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
        supply_backend: crate::control_plane::SupplyBackend::Daemon,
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
