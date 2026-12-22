use std::{sync::Arc, time::Duration};

use candid::{Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::icp_backend::{IcpBackendImpl, NATIVE_ICP_FEE_E8S},
    backend::ledger_history_backend::{
        AccountEntry, IndexLedgerHistory, LedgerHistoryBackend, LedgerParty, LedgerTransfer,
    },
    outbound::{IcpSend, IcpSender},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount,
    outbound::{OutboundIntent, OutboundSender, SendOutcome},
    tokens::chain_token::ChainToken,
};

use crate::{
    accounting::wallet::{WalletFunds, WalletJournal},
    context::{PipelineContext, build_ic_agent},
    liquidation::ledger_party_utils::is_ledger_account,
    persistance::{
        main_transfers::{MainWithdrawalResolution, SendSource, WalletWithdrawal},
        sqlite::SqliteWalStore,
    },
    utils::now_ts,
};

use super::driver::LedgerTransferAttempt;

const SUBMIT_TIMEOUT: Duration = Duration::from_secs(20);
pub(crate) const RECOVERY_DELAY_SECS: i64 = 30;
const LEDGER_EXPIRY_NANOS: u64 = (86_400 + 120) * 1_000_000_000;

fn owner(ctx: &PipelineContext, source: SendSource) -> Principal {
    match source {
        SendSource::Main => ctx.config.liquidator_principal,
        SendSource::Trader => ctx.config.trader_principal,
    }
}

fn sender(
    ctx: &PipelineContext,
    store: &SqliteWalStore,
    withdrawal: &WalletWithdrawal,
) -> Result<IcpSender<IcpBackendImpl<ic_agent::Agent>>, String> {
    let store = store.clone();
    let id = withdrawal.id.clone();
    let agent = match withdrawal.source {
        SendSource::Main => ctx.agent.clone(),
        SendSource::Trader => Arc::new(build_ic_agent(&ctx.config.ic_url, ctx.config.trader_identity.clone())?),
    };
    if agent.get_principal().map_err(|error| error.to_string())? != withdrawal.owner {
        return Err("Signing identity differs from the saved wallet owner".into());
    }
    Ok(IcpSender::new(
        Arc::new(IcpBackendImpl::new(agent).with_ingress(Arc::new(move |update| {
            store
                .track_transfer(
                    &id,
                    update,
                    crate::persistance::main_transfers::TransferJournal::WalletSend,
                )
                .map_err(|error| error.to_string())
        }))),
        Account::from(withdrawal.owner),
    ))
}

/// Admits and journals a wallet withdrawal before sending the saved transfer.
#[allow(dead_code, reason = "Operator withdrawals are called from the CLI and TUI binary.")]
pub(crate) async fn withdraw(
    ctx: &PipelineContext,
    source: SendSource,
    token: ChainToken,
    to: ChainAccount,
    amount: Nat,
) -> Result<String, String> {
    let ChainToken::Icp { ledger, .. } = token else {
        return Err("a wallet journal withdrawal requires an ICP ledger".into());
    };
    let store = SqliteWalStore::new(&ctx.config.db_path).map_err(|error| error.to_string())?;
    let mut withdrawal = WalletWithdrawal {
        source,
        id: uuid::Uuid::new_v4().to_string(),
        owner: owner(ctx, source),
        ledger,
        lending: ctx.config.lending_canister,
        network: ctx.config.ic_url.clone(),
        created_at: now_ts(),
        prepared: None,
        approval: None,
        balance_before: None,
        transfer_ingress: None,
    };
    let sender = sender(ctx, &store, &withdrawal)?;
    tokio::time::timeout(
        SUBMIT_TIMEOUT,
        prepare(ctx, &store, &sender, token, to, amount, &mut withdrawal),
    )
    .await
    .map_err(|_| "Wallet withdrawal balance check timed out".to_string())??;
    let submit = finish(&store, &sender, &withdrawal, LedgerTransferAttempt::First);
    tokio::time::timeout(SUBMIT_TIMEOUT, submit)
        .await
        .map_err(|_| {
            format!(
                "Wallet withdrawal {} still pending after the ledger timed out",
                withdrawal.id
            )
        })?
}

/// Checks the live balance and records the exact transfer before sending.
async fn prepare(
    ctx: &PipelineContext,
    store: &SqliteWalStore,
    sender: &IcpSender<IcpBackendImpl<ic_agent::Agent>>,
    token: ChainToken,
    to: ChainAccount,
    amount: Nat,
    withdrawal: &mut WalletWithdrawal,
) -> Result<(), String> {
    if amount == 0u8 {
        return Err("Wallet withdrawal amount must be positive".into());
    }
    let funds = WalletFunds::read(store, ctx.agent.as_ref(), withdrawal.source.wallet(withdrawal.owner), withdrawal.ledger)
        .await
        .map_err(|error| error.to_string())?;
    let intent = OutboundIntent {
        token,
        to,
        amount_native: amount,
    };
    let fee = if matches!(intent.to, ChainAccount::IcpLedger(_)) {
        Nat::from(NATIVE_ICP_FEE_E8S)
    } else {
        ctx.agent
            .call_update(
                &withdrawal.ledger,
                "icrc1_fee",
                Encode!().map_err(|error| error.to_string())?,
            )
            .await?
    };
    withdrawal.prepared = Some(sender.prepare_with_fee(&intent, fee)?);
    withdrawal.balance_before = Some(funds.observed().clone());
    store
        .prepare_wallet_withdrawal(withdrawal, &funds)
        .map_err(|error| error.to_string())
}

async fn finish(
    store: &SqliteWalStore,
    sender: &dyn OutboundSender,
    withdrawal: &WalletWithdrawal,
    attempt: LedgerTransferAttempt,
) -> Result<String, String> {
    let prepared = withdrawal
        .prepared
        .as_ref()
        .ok_or("Wallet withdrawal was not prepared")?;
    let result = match attempt.send(sender, prepared).await {
        SendOutcome::Landed { receipt } => Ok(receipt),
        SendOutcome::NeverLanded { reason }
        | SendOutcome::BelowMinimum { reason }
        | SendOutcome::Reverted { reason } => Err(reason),
        SendOutcome::Open { reason } | SendOutcome::InFlight { reason } | SendOutcome::Deferred { reason } => {
            return Err(format!("Wallet withdrawal {} still pending: {reason}", withdrawal.id));
        }
    };
    store.finish_wallet_withdrawal(&withdrawal.id).map_err(|error| {
        format!(
            "Wallet withdrawal {} finished with {result:?}; journal update failed: {error}",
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
        .prepared_wallet_withdrawal(id)?
        .context("no prepared wallet withdrawal with that ID")?;
    ensure!(
        withdrawal.owner == owner(ctx, withdrawal.source)
            && withdrawal.lending == ctx.config.lending_canister
            && withdrawal.network == ctx.config.ic_url,
        "saved wallet withdrawal uses a different owner or network"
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
                .context("block was not found in wallet history")?;
            ensure!(
                matches_wallet_transfer(withdrawal.owner.into(), &transfer, &landed, created_at),
                "block does not match the saved transfer's source, destination, amount and creation time"
            );
        }
        MainWithdrawalResolution::Absent { evidence } => {
            ensure!(transfer_expired(&transfer, now_ts()), "ledger transfer has not expired");
            ensure!(!evidence.trim().is_empty(), "verified absence requires ledger evidence");
        }
    }
    store.resolve_wallet_withdrawal(&withdrawal.id, resolution)
}

fn matches_wallet_transfer(
    source: Account,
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
    is_ledger_account(&transfer.from, source)
        && destination_matches
        && transfer.amount == send.amount
        && created_at == Some(send.created_at_time_nanos)
}

fn transfer_expired(send: &IcpSend, now: i64) -> bool {
    let now = (now.max(0) as u64).saturating_mul(1_000_000_000);
    now > send.created_at_time_nanos.saturating_add(LEDGER_EXPIRY_NANOS)
}

/// Releases an expired send only if the balance, the journal and the indexed credits agree.
async fn unchanged_balance<A: PipelineAgent>(
    agent: &A,
    history: &dyn LedgerHistoryBackend,
    store: &SqliteWalStore,
    withdrawal: &WalletWithdrawal,
    send: &IcpSend,
) -> anyhow::Result<bool> {
    let Some(expected) = &withdrawal.balance_before else {
        return Ok(false);
    };
    if send.ledger != withdrawal.ledger || !transfer_expired(send, now_ts()) {
        return Ok(false);
    }
    let owner = withdrawal.owner;
    let ledger = withdrawal.ledger;
    let wallet = withdrawal.source.wallet(owner);
    let before = store.obligations(wallet, ledger)?;
    let account = Account::from(owner);
    let observed: Nat = agent
        .call_update(&ledger, "icrc1_balance_of", Encode!(&account)?)
        .await
        .map_err(anyhow::Error::msg)?;
    if observed != *expected {
        return Ok(false);
    }
    let since = (withdrawal.created_at.saturating_sub(120).max(0) as u64).saturating_mul(1_000_000_000);
    let transfers = history
        .verified_transfers_since(ledger, account, since)
        .await
        .map_err(anyhow::Error::msg)?;
    Ok(transfers.is_empty() && store.obligations(wallet, ledger)? == before)
}

/// Returns only a proven credit, even when the scanned window could prove absence.
pub(crate) async fn landed_wallet_transfer<F: Future<Output = Result<Vec<AccountEntry>, String>> + Send>(
    history: impl Fn(Option<u64>) -> F + Send,
    source: Account,
    send: &IcpSend,
) -> Result<Option<u64>, String> {
    Ok(match transfer_evidence(history, source, send).await? {
        Some(MainWithdrawalResolution::Landed { block }) => Some(block),
        _ => None,
    })
}

/// Checks both time boundaries before treating an indexed transfer window as complete.
async fn transfer_evidence<F: Future<Output = Result<Vec<AccountEntry>, String>> + Send>(
    history: impl Fn(Option<u64>) -> F + Send,
    source: Account,
    send: &IcpSend,
) -> Result<Option<MainWithdrawalResolution>, String> {
    let mut complete = true;
    let mut before = None;
    let start = send.created_at_time_nanos.saturating_sub(120_000_000_000);
    let end = send.created_at_time_nanos.saturating_add(LEDGER_EXPIRY_NANOS);
    let mut covers_end = false;
    let mut previous = u64::MAX;
    for _ in 0..10 {
        let entries = history(before).await?;
        if entries.is_empty() {
            break;
        }
        for entry in entries {
            if before.is_some_and(|cursor| entry.index >= cursor) {
                return Ok(None);
            }
            before = Some(entry.index);
            if entry.debit_only() {
                continue;
            }
            let Some((tx, _)) = entry.transfer else {
                complete = false;
                continue;
            };
            if entry.created_at.is_none() && is_ledger_account(&tx.from, source) && tx.amount == send.amount {
                complete = false;
            }
            if matches_wallet_transfer(source, send, &tx, entry.created_at) {
                return Ok(Some(MainWithdrawalResolution::Landed { block: entry.index }));
            }
            let Some(at) = tx.timestamp_nanos.filter(|at| *at != 0 && *at <= previous) else {
                complete = false;
                continue;
            };
            previous = at;
            covers_end |= at > end;
            if complete && at < start {
                return Ok(covers_end.then(|| MainWithdrawalResolution::Absent {
                    evidence: format!("indexed wallet account covers {start} through {end}"),
                }));
            }
        }
    }
    Ok(None)
}

/// Rechecks a saved wallet withdrawal while the ledger can still identify its exact transfer.
pub(crate) async fn recover(ctx: &PipelineContext, store: &SqliteWalStore) -> anyhow::Result<()> {
    for withdrawal in store.pending_wallet_withdrawals()? {
        if withdrawal.owner != owner(ctx, withdrawal.source)
            || withdrawal.lending != ctx.config.lending_canister
            || withdrawal.network != ctx.config.ic_url
            || now_ts().saturating_sub(withdrawal.created_at) < RECOVERY_DELAY_SECS
        {
            continue;
        }
        if let Some(approval) = &withdrawal.approval {
            use ic_agent::agent::RequestStatusResponse;
            store.mark_wallet_withdrawal_checked(&withdrawal.id)?;
            let status = tokio::time::timeout(
                SUBMIT_TIMEOUT,
                ctx.agent.read_ingress_status(withdrawal.ledger, &approval.id),
            )
            .await;
            match status {
                Ok(Ok(RequestStatusResponse::Rejected(_) | RequestStatusResponse::Replied(_))) => {}
                Ok(Ok(RequestStatusResponse::Received | RequestStatusResponse::Processing)) => break,
                _ if !approval.expired(now_ts()) => break,
                _ => {}
            }
            store.finish_wallet_withdrawal(&withdrawal.id)?;
            break;
        }
        let Some(prepared) = withdrawal.prepared.as_ref() else {
            continue;
        };
        let sender = sender(ctx, store, &withdrawal).map_err(anyhow::Error::msg)?;
        store.mark_wallet_withdrawal_checked(&withdrawal.id)?;
        if now_ts().saturating_sub(withdrawal.created_at) > sender.open_window_secs(prepared) {
            let send = IcpSend::from_prepared(prepared).map_err(anyhow::Error::msg)?;
            let evidence = async {
                let history = IndexLedgerHistory::new(ctx.agent.clone());
                if send.ledger != withdrawal.ledger {
                    anyhow::bail!("prepared transfer uses a different ledger");
                }
                let pages = history
                    .replicated_pages(send.ledger, withdrawal.owner.into())
                    .await
                    .map_err(anyhow::Error::msg)?;
                if let Some(proof) = transfer_evidence(|before| pages.page(before, 100), withdrawal.owner.into(), &send)
                    .await
                    .map_err(anyhow::Error::msg)?
                {
                    return Ok::<_, anyhow::Error>(Some(proof));
                }
                let unchanged = unchanged_balance(ctx.agent.as_ref(), &history, store, &withdrawal, &send).await?;
                Ok(unchanged.then(|| MainWithdrawalResolution::Absent {
                    evidence: "expired transfer, unchanged wallet balance and no intervening transfers".into(),
                }))
            };
            match tokio::time::timeout(SUBMIT_TIMEOUT, evidence).await {
                Ok(Ok(Some(proof))) => store.resolve_wallet_withdrawal(&withdrawal.id, proof)?,
                _ => {
                    tracing::warn!(id = %withdrawal.id, ledger = %withdrawal.ledger, amount = %send.amount, "Wallet withdrawal requires ledger reconciliation")
                }
            }
            break;
        }
        let recheck = finish(store, &sender, &withdrawal, LedgerTransferAttempt::Replay);
        match tokio::time::timeout(Duration::from_secs(10), recheck).await {
            Ok(Ok(receipt)) => {
                tracing::info!(id = %withdrawal.id, ledger = %withdrawal.ledger, %receipt, "Wallet withdrawal confirmed")
            }
            Ok(Err(reason)) => tracing::debug!(id = %withdrawal.id, %reason, "Wallet withdrawal rechecked"),
            Err(_) => tracing::debug!(id = %withdrawal.id, "Wallet withdrawal recheck timed out"),
        }
        break;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/main_wallet.rs"]
mod tests;
