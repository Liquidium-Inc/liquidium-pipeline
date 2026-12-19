use candid::Nat;
use num_traits::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::{
    executors::executor::ExecutorRequest,
    finalizers::finalizer::{FinalizerResult, UnswappedCollateral},
    stages::executor::{ExecutionReceipt, ExecutionStatus},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Profit {
    Estimated(i128),
    Realized(i128),
}

impl Profit {
    pub fn amount(self) -> i128 {
        match self {
            Self::Estimated(value) | Self::Realized(value) => value,
        }
    }

    pub fn realized(self) -> Option<i128> {
        match self {
            Self::Realized(value) => Some(value),
            Self::Estimated(_) => None,
        }
    }

    pub fn estimated(self) -> Option<i128> {
        match self {
            Self::Estimated(value) => Some(value),
            Self::Realized(_) => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiquidationOutcome {
    pub request: ExecutorRequest,
    pub execution_receipt: ExecutionReceipt,
    pub finalizer_result: FinalizerResult,
    pub status: ExecutionStatus,
    pub expected_profit: i128,
    pub profit: Profit,
    pub round_trip_secs: Option<i64>,
}
impl LiquidationOutcome {
    /// Returns `Recovered` or `Kept` for a row whose collateral no venue could swap, else the execution status.
    pub fn formatted_status(&self) -> String {
        match (&self.status, self.finalizer_result.unswapped) {
            (ExecutionStatus::Success, Some(UnswappedCollateral::Recovered)) => "Recovered".to_string(),
            (ExecutionStatus::Success, Some(UnswappedCollateral::Kept)) => "Kept".to_string(),
            (status, _) => status.description(),
        }
    }

    /// Returns the finalizer's reason for a successful row. A failed row has its reason in the status already.
    pub fn note(&self) -> Option<String> {
        match self.status {
            ExecutionStatus::Success => self.finalizer_result.reason.clone(),
            _ => None,
        }
    }

    fn scale(&self, amount: &Nat, decimals: u8) -> f64 {
        let raw = amount.0.to_f64().unwrap_or(0.0);
        raw / 10f64.powi(decimals as i32)
    }

    pub fn formatted_debt_repaid(&self) -> String {
        let lr = match &self.execution_receipt.liquidation_result {
            Some(v) => v,
            None => return format!("0 {}", self.request.debt_asset.symbol()),
        };

        let scaled = self.scale(&lr.amounts.debt_repaid, self.request.debt_asset.decimals());
        format!("{scaled} {}", self.request.debt_asset.symbol())
    }

    pub fn formatted_received_collateral(&self) -> String {
        let lr = match &self.execution_receipt.liquidation_result {
            Some(v) => v,
            None => return format!("0 {}", self.request.collateral_asset.symbol()),
        };

        let token = &self.request.collateral_asset;
        if lr.collateral_share_receiver.is_some() {
            let scaled = self.scale(&lr.amounts.share_payout_native(), token.decimals());
            return format!("{scaled} {} in shares", token.symbol());
        }
        let scaled = self.scale(&lr.amounts.collateral_received, token.decimals());
        format!("{scaled} {}", token.symbol())
    }

    pub fn formatted_swap_output(&self) -> String {
        let Some(result) = &self.finalizer_result.swap_result else {
            return format!("0 {}", self.request.debt_asset.symbol());
        };

        let scaled = self.scale(&result.receive_amount, self.request.debt_asset.decimals());
        format!("{scaled} {}", self.request.debt_asset.symbol())
    }

    pub fn profit_delta(&self) -> i128 {
        self.profit.amount().saturating_sub(self.expected_profit)
    }

    pub fn formatted_profit(&self) -> String {
        let scaled = (self.profit.amount() as f64) / 10f64.powi(self.request.debt_asset.decimals() as i32);
        let prefix = if matches!(self.profit, Profit::Estimated(_)) {
            "Est. "
        } else {
            ""
        };
        format!("{prefix}{scaled} {}", self.request.debt_asset.symbol())
    }

    pub fn formatted_expected_profit(&self) -> String {
        let scaled = (self.expected_profit as f64) / 10f64.powi(self.request.debt_asset.decimals() as i32);
        format!("{scaled} {}", self.request.debt_asset.symbol())
    }

    pub fn formatted_profit_delta(&self) -> String {
        let delta = self.profit_delta();
        let decimals = self.request.debt_asset.decimals() as i32;

        let abs_scaled = (delta.unsigned_abs() as f64) / 10f64.powi(decimals);
        let prefix = if delta >= 0 { "+" } else { "-" };

        format!("{prefix}{:.3}", abs_scaled)
    }

    pub fn formatted_round_trip_secs(&self) -> String {
        self.round_trip_secs
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".to_string())
    }

    pub fn formatted_swapper(&self) -> String {
        if let Some(swapper) = &self.finalizer_result.swapper {
            return swapper.clone();
        }

        if self.execution_receipt.request.swap_args.is_none() {
            return "none".to_string();
        }

        if let Some(result) = &self.finalizer_result.swap_result {
            if let Some(leg) = result.legs.first() {
                return leg.venue.clone();
            }

            return "mexc".to_string();
        }

        "unknown".to_string()
    }
}
