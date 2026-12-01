use std::collections::HashMap;
use std::env;
use std::time::Duration;

use async_trait::async_trait;

use liquidium_pipeline_connectors::backend::cex_backend::{
    BuyOrderInputMode, CexBackend, CexBackendError, DepositAddress, FundingRoute, FundingRouteError, OrderBook,
    OrderBookLevel, PriceLimit, SwapExecutionOptions, SwapFillReport, WithdrawError, WithdrawStatus,
    WithdrawStatusSnapshot, WithdrawTerms, WithdrawalReceipt,
};
use log::{debug, info, warn};
use rust_decimal::{Decimal, RoundingStrategy};
use serde_json::Value;

use crate::swappers::model::BPS_PER_RATIO_UNIT;

/// Default orderbook depth level used for quote-cost and preview estimations.
const DEFAULT_ORDERBOOK_DEPTH_LIMIT: u32 = 50;
/// Default record limit for withdrawal history lookups.
const DEFAULT_WITHDRAW_HISTORY_LIMIT: u32 = 50;
/// MEXC spot fee assumption used to convert gross fills into net-usable output.
const MEXC_SPOT_FEE_BPS: f64 = 5.01;
/// Tiny safety increment to avoid borderline balance/rounding rejections between legs.
const ROUND_HANDLER: f64 = 0.01;
/// Hard cap for fee inputs; values above this are treated as invalid.
const MAX_TAKER_FEE_BPS: f64 = 10_000.0;

use mexc_rs::spot::{
    MexcSpotApiClientWithAuthentication,
    v3::{
        self,
        account_information::{AccountBalance, AccountInformationEndpoint},
        cancel_order::{CancelOrderEndpoint, CancelOrderParams},
        deposit_address::DepositAddressEndpoint,
        depth::{DepthEndpoint, DepthParams},
        enums::{OrderSide, OrderStatus},
        get_order::{GetOrderEndpoint, GetOrderParams},
        order::{OrderEndpoint, OrderParams},
        withdraw::{WithdrawEndpoint, WithdrawHistoryRecord, WithdrawHistoryRequest, WithdrawRequest},
    },
};

use num_traits::{FromPrimitive, ToPrimitive};

#[path = "adapter/assets.rs"]
mod assets;
#[path = "adapter/backend.rs"]
mod backend;
#[path = "adapter/errors.rs"]
mod errors;
#[path = "adapter/filters.rs"]
mod filters;
#[path = "adapter/order_sizing.rs"]
mod order_sizing;
#[path = "adapter/orders.rs"]
mod orders;
#[cfg(test)]
#[path = "adapter/tests.rs"]
mod tests;
#[path = "adapter/withdraw_status.rs"]
mod withdraw_status;
#[path = "adapter/withdraw_terms.rs"]
mod withdraw_terms;

use assets::*;
use errors::*;
use filters::*;
use order_sizing::*;
pub use orders::LimitOrderReport;
use withdraw_status::*;
use withdraw_terms::*;

/// The real MEXC REST origin.
const MEXC_API_BASE: &str = "https://api.mexc.com";
/// TCP/TLS connect deadline for unsigned MEXC REST metadata calls.
const MEXC_HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Total request deadline for unsigned MEXC REST metadata calls.
const MEXC_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Builds the HTTP client for MEXC metadata reads with finite connect and total deadlines.
fn build_mexc_http_client(connect_timeout: Duration, request_timeout: Duration) -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .connect_timeout(connect_timeout)
        .timeout(request_timeout)
        .build()
        .map_err(|e| format!("failed to build MEXC HTTP client: {e}"))
}

pub struct MexcClient {
    inner: tokio::sync::Mutex<MexcSpotApiClientWithAuthentication>,
    symbol_filters: tokio::sync::Mutex<HashMap<String, SymbolFilters>>,
    coin_config: CoinConfigCache,
    http: reqwest::Client,
    /// The origin of unsigned metadata reads, the same as the signed client's.
    api_base: String,
}

impl MexcClient {
    /// A client of the real MEXC, or of the workbench's local MEXC in a simulator build.
    pub fn new(api_key: &str, secret: &str) -> Result<Self, String> {
        let api_base = crate::simulator::mexc_api_base()?.unwrap_or_else(|| MEXC_API_BASE.to_string());
        Self::new_with_base_and_timeouts(
            api_base,
            api_key,
            secret,
            MEXC_HTTP_CONNECT_TIMEOUT,
            MEXC_HTTP_REQUEST_TIMEOUT,
        )
    }

    fn new_with_base_and_timeouts(
        api_base: String,
        api_key: &str,
        secret: &str,
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Result<Self, String> {
        let api = MexcSpotApiClientWithAuthentication::new(
            mexc_rs::spot::MexcSpotApiEndpoint::Custom(api_base.clone()),
            api_key.to_string(),
            secret.to_string(),
        );
        let http = build_mexc_http_client(connect_timeout, request_timeout)?;
        Ok(Self {
            inner: tokio::sync::Mutex::new(api),
            symbol_filters: tokio::sync::Mutex::new(HashMap::new()),
            coin_config: CoinConfigCache::default(),
            http,
            api_base,
        })
    }

    /// Finds a recent withdrawal by its MEXC id or by our order id.
    pub async fn find_withdraw_record(
        &self,
        coin: &str,
        withdraw_id: &str,
    ) -> Result<Option<WithdrawHistoryRecord>, String> {
        let ex = self.inner.lock().await;
        // Older durable rows retain the planned symbol, not the alias MEXC
        // accepted. Search the same candidates as submission, matching only the
        // durable withdrawal ID; absence under one alias is not non-delivery.
        for (index, candidate) in mexc_withdraw_coin_candidates(coin).into_iter().enumerate() {
            let records = match ex
                .withdraw_history(WithdrawHistoryRequest {
                    coin: Some(candidate),
                    status: None,
                    limit: Some(DEFAULT_WITHDRAW_HISTORY_LIMIT),
                    start_time: None,
                    end_time: None,
                })
                .await
            {
                Ok(records) => records,
                Err(error) if is_coin_missing(&error) => continue,
                // The planned coin must answer, so only an alias may be skipped.
                Err(error) if index > 0 && is_unlisted_alias(&error) => continue,
                Err(error) => return Err(error.to_string()),
            };
            let found = records
                .into_iter()
                .find(|record| record.id == withdraw_id || record.withdraw_order_id.as_deref() == Some(withdraw_id));
            if found.is_some() {
                return Ok(found);
            }
        }
        Ok(None)
    }

    pub fn from_env() -> Result<Self, String> {
        let api_key = env::var("CEX_MEXC_API_KEY").map_err(|_| "CEX_MEXC_API_KEY not set".to_string())?;
        let api_secret = env::var("CEX_MEXC_API_SECRET").map_err(|_| "CEX_MEXC_API_SECRET not set".to_string())?;

        Self::new(&api_key, &api_secret)
    }

}

