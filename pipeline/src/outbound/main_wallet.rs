use std::{sync::Arc, time::Duration};

use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::icp_backend::{IcpBackendImpl, NATIVE_ICP_FEE_E8S},
    backend::ledger_history_backend::{IndexLedgerHistory, LedgerParty, LedgerTransfer},
    outbound::{IcpSend, IcpSender},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    outbound::{OutboundIntent, OutboundSender, SendOutcome},
    tokens::chain_token::ChainToken,
};

use crate::{
    context::PipelineContext,
    liquidation::ledger_party_utils::{is_default_account, is_ledger_account},
    persistance::{
        main_wallet::{MainWithdrawal, MainWithdrawalResolution},
        sqlite::SqliteWalStore,
    },
    utils::now_ts,
};

use super::driver::LedgerTransferAttempt;

const SUBMIT_TIMEOUT: Duration = Duration::from_secs(20);
const RECOVERY_DELAY_SECS: i64 = 30;

fn sender(ctx: &PipelineContext, store: &SqliteWalStore, id: &str) -> IcpSender<IcpBackendImpl<ic_agent::Agent>> {
    let store = store.clone();
    let id = id.to_owned();
    IcpSender::new(
        Arc::new(
            IcpBackendImpl::new(ctx.agent.clone()).with_ingress(Arc::new(move |update| {
                store.track_transfer(&id, update).map_err(|error| error.to_string())
            })),
        ),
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
    let sender = sender(ctx, &store, &withdrawal.id);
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
    let revision = store
        .begin_main_read(&withdrawal.network, withdrawal.owner, withdrawal.ledger)
        .map_err(|error| error.to_string())?;
    let balance: Nat = ctx
        .agent
        .call_update(
            &withdrawal.ledger,
            "icrc1_balance_of",
            Encode!(&Account::from(withdrawal.owner)).map_err(|error| error.to_string())?,
        )
        .await?;
    let cutoff = crate::persistance::main_wallet::capacity::ledger_cutoff(ctx.agent.as_ref(), withdrawal.ledger).await;
    store
        .finish_main_read(withdrawal.ledger, revision, &balance, cutoff)
        .map_err(|error| error.to_string())?;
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
    use crate::persistance::main_wallet::capacity::Outcome;
    let outcome = if result.is_ok() {
        Outcome::Debited
    } else {
        Outcome::Refused
    };
    store.finish_send(&withdrawal.id, outcome).map_err(|error| {
        format!(
            "Main withdrawal {} finished with {result:?}; journal update failed: {error}",
            withdrawal.id
        )
    })?;
    result
}

/// Closes a saved withdrawal with an exact block or verified absence after ledger expiry.
pub(crate) async fn reconcile(
    ctx: &PipelineContext,
    id: &str,
    resolution: MainWithdrawalResolution,
) -> anyhow::Result<()> {
    use anyhow::{Context, ensure};

    let store = SqliteWalStore::new(&ctx.config.db_path)?;
    let withdrawal = store
        .prepared_main_withdrawal(id)?
        .context("no prepared Main withdrawal with that ID")?;
    ensure!(
        withdrawal.owner == ctx.config.liquidator_principal
            && withdrawal.lending == ctx.config.lending_canister
            && withdrawal.network == ctx.config.ic_url,
        "saved Main withdrawal uses a different owner or network"
    );
    let prepared = withdrawal.prepared.as_ref().context("missing prepared transfer")?;
    let transfer = IcpSend::from_prepared(prepared).map_err(anyhow::Error::msg)?;
    ensure!(
        transfer.ledger == withdrawal.ledger,
        "prepared transfer uses a different ledger"
    );
    match &resolution {
        MainWithdrawalResolution::Landed { block } => {
            let index = IndexLedgerHistory::new(ctx.agent.clone());
            let (landed, created_at) = index
                .transfer_at(withdrawal.ledger, Account::from(withdrawal.owner), *block)
                .await
                .map_err(anyhow::Error::msg)?
                .context("block was not found in Main wallet history")?;
            ensure!(
                matches_main_withdrawal(withdrawal.owner, &transfer, &landed, created_at),
                "block does not match the saved transfer's source, destination, amount and creation time"
            );
        }
        MainWithdrawalResolution::Absent { evidence } => {
            // Waits through the ledger's deduplication window and permitted clock drift.
            const ABSENCE_AGE_SECS: i64 = 86_400 + 120;
            let created_at = i64::try_from(transfer.created_at_time_nanos / 1_000_000_000)?;
            ensure!(
                now_ts().saturating_sub(created_at) > ABSENCE_AGE_SECS,
                "ledger transfer has not expired"
            );
            ensure!(!evidence.trim().is_empty(), "verified absence requires ledger evidence");
        }
    }
    store.resolve_main_withdrawal(&withdrawal, resolution)
}

fn matches_main_withdrawal(
    owner: Principal,
    send: &IcpSend,
    transfer: &LedgerTransfer,
    created_at: Option<u64>,
) -> bool {
    let destination_matches = match &send.to {
        ChainAccount::Icp(account) => is_ledger_account(&transfer.to, *account),
        ChainAccount::IcpLedger(expected) => {
            matches!(&transfer.to, LedgerParty::AccountId(actual) if expected.eq_ignore_ascii_case(actual))
        }
        _ => false,
    };
    is_default_account(&transfer.from, owner)
        && destination_matches
        && transfer.amount == send.amount
        && created_at == Some(send.created_at_time_nanos)
}

/// Checks both time boundaries before treating an indexed transfer window as complete.
async fn transfer_evidence(
    ctx: &PipelineContext,
    withdrawal: &MainWithdrawal,
    send: &IcpSend,
) -> Result<Option<MainWithdrawalResolution>, String> {
    let history = IndexLedgerHistory::new(ctx.agent.clone());
    let mut before = None;
    let start = send.created_at_time_nanos.saturating_sub(120_000_000_000);
    let end = send.created_at_time_nanos.saturating_add(86_520_000_000_000);
    let mut covers_end = false;
    let mut previous = u64::MAX;
    for _ in 0..10 {
        let entries = history
            .evidence_page(withdrawal.ledger, withdrawal.owner.into(), before, 100)
            .await?;
        if entries.is_empty() {
            break;
        }
        for entry in entries {
            if before.is_some_and(|cursor| entry.index >= cursor) {
                return Ok(None);
            }
            before = Some(entry.index);
            let Some((tx, _)) = entry.transfer else { continue };
            if matches_main_withdrawal(withdrawal.owner, send, &tx, entry.created_at) {
                return Ok(Some(MainWithdrawalResolution::Landed { block: entry.index }));
            }
            let Some(at) = tx.timestamp_nanos else { return Ok(None) };
            if at > previous {
                return Ok(None);
            }
            previous = at;
            covers_end |= at > end;
            if at < start {
                return Ok(covers_end.then(|| MainWithdrawalResolution::Absent {
                    evidence: format!("indexed Main account covers {start} through {end}"),
                }));
            }
        }
    }
    Ok(None)
}

/// Rechecks a saved Main withdrawal while the ledger can still identify its exact transfer.
pub(crate) async fn recover(ctx: &PipelineContext, store: &SqliteWalStore) -> anyhow::Result<()> {
    store.expire_unprepared_main_withdrawals()?;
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
        let sender = sender(ctx, store, &withdrawal.id);
        store.mark_main_withdrawal_checked(&withdrawal.id)?;
        if now_ts().saturating_sub(withdrawal.created_at) > sender.open_window_secs(prepared) {
            let send = IcpSend::from_prepared(prepared).map_err(anyhow::Error::msg)?;
            match tokio::time::timeout(SUBMIT_TIMEOUT, transfer_evidence(ctx, &withdrawal, &send)).await {
                Ok(Ok(Some(proof))) => store.resolve_main_withdrawal(&withdrawal, proof)?,
                _ => {
                    tracing::warn!(id = %withdrawal.id, ledger = %withdrawal.ledger, amount = %send.amount, "Main withdrawal requires ledger reconciliation")
                }
            }
            break;
        }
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

/// Verifies an operator transfer tagged for Main before making it available.
pub(crate) async fn confirm_topup(ctx: &PipelineContext, ledger: Principal, block: u64) -> anyhow::Result<()> {
    use anyhow::{Context, ensure};
    let owner = ctx.config.liquidator_principal;
    let network = &ctx.config.ic_url;
    let store = SqliteWalStore::new(&ctx.config.db_path)?;
    let revision = store.begin_main_read(network, owner, ledger)?;
    let history = IndexLedgerHistory::new(ctx.agent.clone());
    let (entry, _) = history
        .transfer_at(ledger, owner.into(), block)
        .await
        .map_err(anyhow::Error::msg)?
        .context("top-up block not found")?;
    ensure!(
        entry.index == block
            && is_default_account(&entry.to, owner)
            && !is_default_account(&entry.from, owner)
            && entry.amount != 0u8
            && entry.memo.as_deref() == Some(b"liquidium-topup"),
        "expected an incoming Main transfer with memo liquidium-topup"
    );
    let observed: Nat = ctx
        .agent
        .call_update(&ledger, "icrc1_balance_of", Encode!(&Account::from(owner))?)
        .await
        .map_err(anyhow::Error::msg)?;
    store.match_topup(network, owner, ledger, block, &entry.amount, &observed, revision)
}
