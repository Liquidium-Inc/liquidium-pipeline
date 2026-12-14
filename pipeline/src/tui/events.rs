use candid::Principal;
use crossterm::event::KeyEvent;

use liquidium_pipeline_connectors::backend::cex_backend::DepositAddress;
use crate::liquidation::supply_service::SupplyOperation;

use super::app::{
    BalancesSnapshot, ExecutionsSnapshot, ProfitsSnapshot, SuppliesSnapshot, SupplySnapshotError, WalSnapshot,
};

pub(super) enum UiEvent {
    Input(KeyEvent),
    Paste(String),
    /// Sent when the terminal can no longer be read, for example after its session was closed.
    InputClosed,
    Tick,
    AppendLogLines(Vec<String>),
    PrependLogLines(Vec<String>),
    DaemonPaused(Result<bool, String>),
    ShareProfile(Result<Option<Principal>, String>),
    Wal(Result<WalSnapshot, String>),
    Balances(Result<BalancesSnapshot, String>),
    Supplies(Result<SuppliesSnapshot, SupplySnapshotError>),
    SupplyHistory(Result<Vec<SupplyOperation>, String>),
    Profits(Result<ProfitsSnapshot, String>),
    Executions(Result<ExecutionsSnapshot, String>),
    Withdraw(Result<String, String>),
    /// A deposit-address reply for the lookup with this id.
    Deposit {
        request: u64,
        result: Result<DepositAddress, String>,
    },
}
