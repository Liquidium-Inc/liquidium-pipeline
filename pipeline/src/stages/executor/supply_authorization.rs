use std::time::{Duration, SystemTime, UNIX_EPOCH};

use candid::Principal;
use liquidium_pipeline_connectors::{
    lending::{get_emergency_pause, get_liquidators},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::types::protocol_types::{
    IcpCallerAuth, LendingSignature, LiquidateFromSupplyRequest, SignedLiquidateFromSupplyRequest,
};

use crate::{
    executors::executor::ExecutorRequest,
    liquidation::{
        funding_policy::{FundingConfig, FundingSource, SelectedFunding},
        share_profile_adapter::{ShareProfileError, verify_share_profile},
    },
};

const PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum SupplyAuthorizationError {
    #[error("request does not select supply funding")]
    WalletFunding,
    #[error("LIQUIDATION_PREFERENCE does not allow supply funding")]
    SupplyDisabled,
    #[error("cannot read the submitting principal: {0}")]
    Caller(String),
    #[error("supply funding requires an authenticated submitting principal")]
    AnonymousCaller,
    #[error("selected funding profile {selected} differs from configured profile {expected}")]
    ProfilePinMismatch { selected: Principal, expected: Principal },
    #[error("the funding profile cannot liquidate itself")]
    SelfLiquidation,
    #[error("supply funding requires a positive repayment")]
    ZeroRepayment,
    #[error("the share receiver {receiver} must match funding profile {profile}")]
    ShareReceiverMismatch { receiver: Principal, profile: Principal },
    #[error("supply authorization checks timed out")]
    Timeout,
    #[error("could not check liquidator permissions: {0}")]
    PauseCheck(String),
    #[error("liquidations are paused for caller {0}")]
    CallerPaused(Principal),
    #[error(transparent)]
    LinkedProfile(#[from] ShareProfileError),
    #[error("could not calculate the supply authorization expiry")]
    Clock,
}

/// Prepares ICP caller authorization after read-only permission and profile checks.
pub(super) async fn prepare_supply_authorization<A: PipelineAgent>(
    agent: &A,
    lending: &Principal,
    request: &ExecutorRequest,
    config: &FundingConfig,
) -> Result<SignedLiquidateFromSupplyRequest, SupplyAuthorizationError> {
    let SelectedFunding::Supply { profile } = request.funding else {
        return Err(SupplyAuthorizationError::WalletFunding);
    };
    if !config.preference().contains(&FundingSource::Supply) {
        return Err(SupplyAuthorizationError::SupplyDisabled);
    }
    if let Some(expected) = config.expected_profile
        && profile != expected
    {
        return Err(SupplyAuthorizationError::ProfilePinMismatch {
            selected: profile,
            expected,
        });
    }

    let liquidation = &request.liquidation;
    if liquidation.borrower == profile {
        return Err(SupplyAuthorizationError::SelfLiquidation);
    }
    if liquidation.debt_amount == 0u8 {
        return Err(SupplyAuthorizationError::ZeroRepayment);
    }
    if let Some(receiver) = liquidation.collateral_share_receiver
        && receiver != profile
    {
        return Err(SupplyAuthorizationError::ShareReceiverMismatch { receiver, profile });
    }

    let caller = agent
        .agent()
        .get_principal()
        .map_err(SupplyAuthorizationError::Caller)?;
    if caller == Principal::anonymous() {
        return Err(SupplyAuthorizationError::AnonymousCaller);
    }
    tokio::time::timeout(PREFLIGHT_TIMEOUT, async {
        verify_pause_access(agent, lending, caller).await?;
        verify_share_profile(agent, lending, caller, profile).await?;
        Ok::<(), SupplyAuthorizationError>(())
    })
    .await
    .map_err(|_| SupplyAuthorizationError::Timeout)??;

    let expiry_timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|now| now.as_secs().checked_add(config.supply_expiry_secs()))
        .ok_or(SupplyAuthorizationError::Clock)?;
    Ok(SignedLiquidateFromSupplyRequest {
        data: LiquidateFromSupplyRequest {
            funding_profile: profile,
            liquidation: liquidation.clone(),
            min_collateral_amount: request.min_collateral_amount.clone(),
            expiry_timestamp,
        },
        signature_info: LendingSignature::IcpCaller(IcpCallerAuth {
            principal: caller,
            subaccount: None,
        }),
    })
}

/// Checks the actual submitting caller against the allowlist while the canister is paused.
async fn verify_pause_access<A: PipelineAgent>(
    agent: &A,
    lending: &Principal,
    caller: Principal,
) -> Result<(), SupplyAuthorizationError> {
    let paused = get_emergency_pause(agent, lending)
        .await
        .map_err(SupplyAuthorizationError::PauseCheck)?;
    if paused {
        let allowed = get_liquidators(agent, lending)
            .await
            .map_err(SupplyAuthorizationError::PauseCheck)?;
        if !allowed.contains(&caller) {
            return Err(SupplyAuthorizationError::CallerPaused(caller));
        }
    }
    Ok(())
}
