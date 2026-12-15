use candid::Principal;
use serde::{Deserialize, Serialize};
use std::env;

use crate::swappers::model::amount_after_bps_haircut;
use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;

const DEFAULT_PREFERENCE: &str = "wallet,supply";
const DEFAULT_SUPPLY_COLLATERAL_SLIPPAGE_BPS: u32 = 500;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FundingSource {
    Wallet,
    Supply,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FundingConfigError {
    #[error("{0} must contain Unicode text")]
    Environment(&'static str),
    #[error("LIQUIDATION_PREFERENCE must contain wallet or supply with no empty entries")]
    EmptyPreference,
    #[error("unknown LIQUIDATION_PREFERENCE source: {0}")]
    UnknownSource(String),
    #[error("duplicate LIQUIDATION_PREFERENCE source: {0:?}")]
    DuplicateSource(FundingSource),
    #[error("LIQUIDATION_FUNDING_PROFILE must be a principal: {0}")]
    InvalidProfile(String),
    #[error("SUPPLY_COLLATERAL_SLIPPAGE_BPS must be an integer from 0 to 10000")]
    InvalidSlippage,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundingConfig {
    preference: Vec<FundingSource>,
    pub expected_profile: Option<Principal>,
    collateral_slippage_bps: u32,
}

impl FundingConfig {
    /// Reads the funding preference, optional profile pin, and supply collateral haircut.
    pub fn from_env() -> Result<Self, FundingConfigError> {
        let preference = read("LIQUIDATION_PREFERENCE")?;
        let profile = read("LIQUIDATION_FUNDING_PROFILE")?;
        let slippage = read("SUPPLY_COLLATERAL_SLIPPAGE_BPS")?;
        Self::parse(preference.as_deref(), profile.as_deref(), slippage.as_deref())
    }

    /// Parses explicit settings while defaulting only settings that are absent.
    pub fn parse(
        preference: Option<&str>,
        profile: Option<&str>,
        slippage: Option<&str>,
    ) -> Result<Self, FundingConfigError> {
        let mut sources = Vec::new();
        for value in preference.unwrap_or(DEFAULT_PREFERENCE).split(',') {
            let source = match value.trim().to_ascii_lowercase().as_str() {
                "wallet" => FundingSource::Wallet,
                "supply" => FundingSource::Supply,
                "" => return Err(FundingConfigError::EmptyPreference),
                unknown => return Err(FundingConfigError::UnknownSource(unknown.into())),
            };
            if sources.contains(&source) {
                return Err(FundingConfigError::DuplicateSource(source));
            }
            sources.push(source);
        }
        let expected_profile = profile
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                Principal::from_text(value).map_err(|error| FundingConfigError::InvalidProfile(error.to_string()))
            })
            .transpose()?;
        let collateral_slippage_bps = match slippage {
            None => DEFAULT_SUPPLY_COLLATERAL_SLIPPAGE_BPS,
            Some(value) => value
                .trim()
                .parse::<u32>()
                .ok()
                .filter(|value| *value <= 10_000)
                .ok_or(FundingConfigError::InvalidSlippage)?,
        };
        Ok(Self {
            preference: sources,
            expected_profile,
            collateral_slippage_bps,
        })
    }

    /// Returns eligible funding kinds in the operator's configured order.
    pub fn preference(&self) -> &[FundingSource] {
        &self.preference
    }

    /// Returns the validated haircut applied to gross collateral native units.
    pub fn collateral_slippage_bps(&self) -> u32 {
        self.collateral_slippage_bps
    }

    /// Returns minimum gross collateral after share rounding, before any token transfer fee.
    pub fn minimum_collateral(
        &self,
        gross_after_rounding: &ChainTokenAmount,
    ) -> Result<ChainTokenAmount, FundingConfigError> {
        let minimum = amount_after_bps_haircut(&gross_after_rounding.value, self.collateral_slippage_bps)
            .map_err(|_| FundingConfigError::InvalidSlippage)?;
        Ok(ChainTokenAmount::from_raw(gross_after_rounding.token.clone(), minimum))
    }
}

fn read(name: &'static str) -> Result<Option<String>, FundingConfigError> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(FundingConfigError::Environment(name)),
    }
}
