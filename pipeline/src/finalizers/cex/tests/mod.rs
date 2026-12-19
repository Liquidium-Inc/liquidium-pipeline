use super::*;

use std::collections::HashMap;
use std::sync::Arc;

use candid::{Nat, Principal};
use ic_ledger_types::{AccountIdentifier, Subaccount};
use liquidium_pipeline_connectors::backend::bridge_backend::{
    BridgeDestination, BridgeError, BridgeFeeBudget, BridgeStatus, BridgeSubmission, DepositNotice, MockBridgeBackend,
};
use liquidium_pipeline_connectors::backend::cex_backend::{
    BuyOrderInputMode, CexBackendError, DepositAddress, MockCexBackend, OrderBook, OrderBookLevel, SwapFillReport,
    WithdrawError, WithdrawStatus, WithdrawStatusSnapshot, WithdrawTerms,
};
use liquidium_pipeline_core::account::model::ChainAccount;
use liquidium_pipeline_core::tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount};
use liquidium_pipeline_core::transfer::actions::MockTransferActions;
use liquidium_pipeline_core::types::protocol_types::{
    AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, TransferStatus, TxStatus,
};
use liquidium_pipeline_core::types::side_cost::{CYCLES_DECIMALS, CYCLES_SYMBOL, SideCost};

use crate::executors::executor::ExecutorRequest;
use crate::finalizers::cex::state::{CexDepositState, CexState, CexStep};
use crate::stages::executor::{ExecutionReceipt, ExecutionStatus};
use crate::utils::ICP_LEDGER_PRINCIPAL;
use proptest::prelude::*;

pub(in crate::finalizers::cex) mod support;
use support::*;

fn confirm_saved_withdrawal(backend: &mut MockCexBackend, expected: &'static str) {
    backend
        .expect_get_withdraw_status_snapshot_by_id()
        .times(1)
        .returning(move |_, id| {
            assert_eq!(id, expected);
            Ok(WithdrawStatusSnapshot {
                status: WithdrawStatus::Completed,
                txid: None,
                transaction_fee: Some(0.01),
            })
        });
}

mod bridged_deposit;
mod bridged_withdraw;
mod cksol_return;
mod client_order_ids;
mod deposit;
mod direct_withdraw;
mod execution_records;
mod fill_accounting;
mod fuzz;
mod operator_answers;
mod planning;
mod price_limited_orders;
mod route_costs;
mod routing;
mod saved_bridge_call;
mod trade;
mod uncertain_side_effects;
