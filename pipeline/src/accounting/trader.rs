//! Sizes a swap from the Trader ledger and outstanding journal debits.
use super::wallet::{Wallet, WalletFunds, WalletHold, WalletJournal};
use crate::persistance::{
    FinalizerMetaPayload, LiqMetaWrapper, LiqResultRecord, RecoverySweepStatus, VenueLegStatus,
};
use anyhow::{Result, ensure};
use candid::{Nat, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;

#[derive(Debug, thiserror::Error)]
pub(crate) enum AdmissionError {
    #[error("swap changed during admission")]
    Changed,
    #[error("{0}")]
    Invalid(String),
}

pub(crate) enum Shortfall {
    Waiting(i64),
    Park(String),
}

pub(crate) trait TraderJournal: WalletJournal + Send + Sync {
    /// Records a shortfall only if the same uncommitted swap is still pending.
    fn shortfall(&self, row: &LiqResultRecord, state: Shortfall) -> Result<()>;

    /// Saves the first route and its debit in one transaction.
    fn commit_swap(
        &self,
        row: &mut LiqResultRecord,
        plan: &LiqMetaWrapper,
        trader: Principal,
        funds: &WalletFunds,
    ) -> Result<()>;
}

pub(crate) async fn funds<A: PipelineAgent>(
    store: &dyn TraderJournal,
    agent: &A,
    trader: Principal,
    ledger: Principal,
) -> Result<WalletFunds> {
    let wallet = Wallet::Trader(trader);
    let funds = WalletFunds::read(store, agent, wallet, ledger).await?;
    ensure!(
        funds.unchanged(&store.obligations(wallet, ledger)?),
        WalletHold::Unverified(ledger)
    );
    Ok(funds)
}

/// Checks direct token payouts. Leaves unexpected tokens from share requests to Recovery.
pub(crate) fn check_receiver(meta: &LiqMetaWrapper, trader: Principal) -> Result<()> {
    let request = &meta.receipt.request.liquidation;
    let receiver = request.receiver_address;
    if let Some(result) = &meta.receipt.liquidation_result
        && request.collateral_share_receiver.is_none()
        && result.collateral_share_receiver.is_none()
        && receiver != trader
    {
        return Err(AdmissionError::Invalid(format!(
            "Liquidation {} paid tokens to {receiver}, but the configured Trader is {trader}. Restore the original Trader before releasing this swap.",
            result.id
        )).into());
    }
    Ok(())
}

/// Identifies work that must resume even if the venue already took the tokens.
pub(crate) fn committed(meta: &LiqMetaWrapper) -> bool {
    meta.meta_v2.is_some() || meta.venue_execution.is_some() || !meta.meta.is_empty()
}

/// Returns a marker with zero units after funding so a concurrent read sees the debit.
pub(crate) fn debit(meta: &LiqMetaWrapper, ledger: Principal) -> Option<Nat> {
    let request = &meta.receipt.request;
    let original =
        crate::liquidation::share_position_adapter::ledger_of(&request.collateral_asset).ok() == Some(ledger);
    match meta.meta_v2.as_ref().map(|saved| &saved.payload) {
        Some(FinalizerMetaPayload::MultiVenueSwap(plan)) => {
            let mut total = original.then(Nat::default);
            for leg in &plan.legs {
                let active = matches!(
                    leg.status,
                    VenueLegStatus::Planned | VenueLegStatus::Running | VenueLegStatus::OperatorRequired
                );
                if leg.execution.is_venue(crate::swappers::icpswap::VENUE_ID)
                    && let Ok(budget) = crate::finalizers::icpswap::trader_budget(&leg.execution, ledger)
                {
                    if let Some(amount) = budget {
                        let value = total.get_or_insert_default();
                        if active {
                            *value += amount;
                        }
                    }
                } else if original && active && !funded(&leg.execution) {
                    *total.get_or_insert_default() += leg.request.pay_amount.value.clone();
                }
            }
            total
        }
        Some(FinalizerMetaPayload::RecoverySweep(sweep)) if original => {
            let settled = matches!(
                sweep.status,
                RecoverySweepStatus::Completed | RecoverySweepStatus::Rejected
            ) && meta.meta_v2.as_ref().is_some_and(|saved| saved.validate().is_ok());
            Some(if settled {
                Nat::default()
            } else {
                sweep.amount.value.clone() + sweep.amount.token.fee()
            })
        }
        None if original && request.swap_args.is_some() && committed(meta) => {
            Some(meta.receipt.liquidation_result.as_ref()?.amounts.collateral_received.clone())
        }
        _ => None,
    }
}

/// Reads the venue's durable transfer evidence without guessing from a leg's error text.
fn funded(execution: &crate::persistance::VenueExecutionState) -> bool {
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Funding {
        Cex {
            cex: crate::finalizers::cex::state::CexState,
        },
        Rift {
            rift: crate::finalizers::rift::state::RiftState,
        },
    }
    match serde_json::from_value::<Funding>(execution.state.clone()) {
        Ok(Funding::Cex { cex }) => cex.funds_left_trader_account(),
        Ok(Funding::Rift { rift }) => rift.funds_left_trader_account(),
        Err(_) => false,
    }
}
