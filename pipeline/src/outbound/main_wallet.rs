use std::{sync::Arc, time::Duration};

use candid::{Encode, Nat};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::icp_backend::{IcpBackendImpl, NATIVE_ICP_FEE_E8S},
    outbound::IcpSender,
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    outbound::{OutboundIntent, OutboundSender, SendOutcome},
    tokens::chain_token::ChainToken,
};

use crate::{
    context::PipelineContext,
    persistance::{main_wallet::MainWithdrawal, sqlite::SqliteWalStore},
    utils::now_ts,
};

use super::driver::LedgerTransferAttempt;

const SUBMIT_TIMEOUT: Duration = Duration::from_secs(20);
const RECOVERY_DELAY_SECS: i64 = 30;

fn sender(ctx: &PipelineContext) -> IcpSender<IcpBackendImpl<ic_agent::Agent>> {
    IcpSender::new(
        Arc::new(IcpBackendImpl::new(ctx.agent.clone())),
        Account::from(ctx.config.liquidator_principal),
    )
}

/// Admits and journals a Main withdrawal before sending the saved transfer.
#[allow(dead_code, reason = "Operator withdrawals are called from the CLI and TUI binary.")]
pub(crate) async fn withdraw(
    ctx: &PipelineContext,
    token: ChainToken,
    to: ChainAccount,
    amount: Nat,
) -> Result<String, String> {
    let ChainToken::Icp { ledger, .. } = token else {
        return Err("a Main wallet journal withdrawal requires an ICP ledger".into());
    };
    let store = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| error.to_string())?;
    store
        .expire_unprepared_main_withdrawals()
        .map_err(|error| error.to_string())?;
    let mut withdrawal = MainWithdrawal {
        id: uuid::Uuid::new_v4().to_string(),
        owner: ctx.config.liquidator_principal,
        ledger,
        lending: ctx.config.lending_canister,
        network: ctx.config.ic_url.clone(),
        created_at: now_ts(),
        prepared: None,
    };
    store
        .begin_main_withdrawal(&withdrawal)
        .map_err(|error| error.to_string())?;
    let sender = sender(ctx);
    let prepared = tokio::time::timeout(
        SUBMIT_TIMEOUT,
        prepare(ctx, &store, &sender, token, to, amount, &mut withdrawal),
    )
    .await
    .unwrap_or_else(|_| Err("Main withdrawal balance check timed out".into()));
    if let Err(reason) = prepared {
        store
            .finish_main_withdrawal(&withdrawal.id)
            .map_err(|error| format!("{reason}; could not release withdrawal {}: {error}", withdrawal.id))?;
        return Err(reason);
    }
    let submit = finish(&store, &sender, &withdrawal, LedgerTransferAttempt::First);
    tokio::time::timeout(SUBMIT_TIMEOUT, submit)
        .await
        .map_err(|_| {
            format!(
                "Main withdrawal {} still pending after the ledger timed out",
                withdrawal.id
            )
        })?
}

/// Reads the balance under the journal guard and preserves any proceeds reserved for resupply.
async fn prepare(
    ctx: &PipelineContext,
    store: &SqliteWalStore,
    sender: &IcpSender<IcpBackendImpl<ic_agent::Agent>>,
    token: ChainToken,
    to: ChainAccount,
    amount: Nat,
    withdrawal: &mut MainWithdrawal,
) -> Result<(), String> {
    if amount == 0u8 {
        return Err("Main withdrawal amount must be positive".into());
    }
    let balance: Nat = ctx
        .agent
        .call_update(
            &withdrawal.ledger,
            "icrc1_balance_of",
            Encode!(&Account::from(withdrawal.owner)).map_err(|error| error.to_string())?,
        )
        .await?;
    let intent = OutboundIntent {
        token,
        to,
        amount_native: amount.clone(),
    };
    let (prepared, fee) = if matches!(intent.to, ChainAccount::IcpLedger(_)) {
        (sender.prepare(&intent).await?, Nat::from(NATIVE_ICP_FEE_E8S))
    } else {
        let fee: Nat = ctx
            .agent
            .call_update(
                &withdrawal.ledger,
                "icrc1_fee",
                Encode!().map_err(|error| error.to_string())?,
            )
            .await?;
        (sender.prepare_with_fee(&intent, fee.clone())?, fee)
    };
    let required = amount + fee;
    withdrawal.prepared = Some(prepared);
    withdrawal.created_at = now_ts();
    store
        .prepare_main_withdrawal(withdrawal, &balance, &required)
        .map_err(|error| error.to_string())
}

async fn finish(
    store: &SqliteWalStore,
    sender: &dyn OutboundSender,
    withdrawal: &MainWithdrawal,
    attempt: LedgerTransferAttempt,
) -> Result<String, String> {
    let prepared = withdrawal.prepared.as_ref().ok_or("Main withdrawal was not prepared")?;
    let result = match attempt.send(sender, prepared).await {
        SendOutcome::Landed { receipt } => Ok(receipt),
        SendOutcome::NeverLanded { reason }
        | SendOutcome::BelowMinimum { reason }
        | SendOutcome::Reverted { reason } => Err(reason),
        SendOutcome::Open { reason } | SendOutcome::InFlight { reason } | SendOutcome::Deferred { reason } => {
            return Err(format!("Main withdrawal {} still pending: {reason}", withdrawal.id));
        }
    };
    store.finish_main_withdrawal(&withdrawal.id).map_err(|error| {
        format!(
            "Main withdrawal {} finished with {result:?}; journal update failed: {error}",
            withdrawal.id
        )
    })?;
    result
}

/// Rechecks a saved Main withdrawal while the ledger can still identify its exact transfer.
pub(crate) async fn recover(ctx: &PipelineContext, store: &SqliteWalStore) -> anyhow::Result<()> {
    store.expire_unprepared_main_withdrawals()?;
    let sender = sender(ctx);
    for withdrawal in store.pending_main_withdrawals()? {
        if withdrawal.owner != ctx.config.liquidator_principal
            || withdrawal.lending != ctx.config.lending_canister
            || withdrawal.network != ctx.config.ic_url
            || now_ts().saturating_sub(withdrawal.created_at) < RECOVERY_DELAY_SECS
        {
            continue;
        }
        let Some(prepared) = withdrawal.prepared.as_ref() else {
            continue;
        };
        if now_ts().saturating_sub(withdrawal.created_at) > sender.open_window_secs(prepared) {
            tracing::warn!(id = %withdrawal.id, ledger = %withdrawal.ledger, "Main withdrawal requires ledger reconciliation");
            continue;
        }
        store.mark_main_withdrawal_checked(&withdrawal.id)?;
        let recheck = finish(store, &sender, &withdrawal, LedgerTransferAttempt::Replay);
        match tokio::time::timeout(Duration::from_secs(10), recheck).await {
            Ok(Ok(receipt)) => {
                tracing::info!(id = %withdrawal.id, ledger = %withdrawal.ledger, %receipt, "Main withdrawal confirmed")
            }
            Ok(Err(reason)) => tracing::debug!(id = %withdrawal.id, %reason, "Main withdrawal rechecked"),
            Err(_) => tracing::debug!(id = %withdrawal.id, "Main withdrawal recheck timed out"),
        }
        break;
    }
    Ok(())
}
