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
    context::PipelineContext,
    liquidation::ledger_party_utils::{is_default_account, is_ledger_account},
    persistance::{
        main_transfers::{MainWithdrawal, MainWithdrawalResolution},
        sqlite::SqliteWalStore,
    },
    utils::now_ts,
};

use super::driver::LedgerTransferAttempt;

const SUBMIT_TIMEOUT: Duration = Duration::from_secs(20);
const RECOVERY_DELAY_SECS: i64 = 30;
const LEDGER_EXPIRY_NANOS: u64 = (86_400 + 120) * 1_000_000_000;

fn sender(ctx: &PipelineContext, store: &SqliteWalStore, id: &str) -> IcpSender<IcpBackendImpl<ic_agent::Agent>> {
    let store = store.clone();
    let id = id.to_owned();
    IcpSender::new(
        Arc::new(
            IcpBackendImpl::new(ctx.agent.clone()).with_ingress(Arc::new(move |update| {
                store
                    .track_transfer(
                        &id,
                        update,
                        crate::persistance::main_transfers::TransferJournal::MainSend,
                    )
                    .map_err(|error| error.to_string())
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
    let mut withdrawal = MainWithdrawal {
        id: uuid::Uuid::new_v4().to_string(),
        owner: ctx.config.liquidator_principal,
        ledger,
        lending: ctx.config.lending_canister,
        network: ctx.config.ic_url.clone(),
        created_at: now_ts(),
        prepared: None,
        approval: None,
        balance_before: None,
        transfer_ingress: None,
    };
    let sender = sender(ctx, &store, &withdrawal.id);
    tokio::time::timeout(
        SUBMIT_TIMEOUT,
        prepare(ctx, &store, &sender, token, to, amount, &mut withdrawal),
    )
    .await
    .map_err(|_| "Main withdrawal balance check timed out".to_string())??;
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

/// Checks the live balance and records the exact transfer before sending.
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
    let funds = crate::liquidation::funding_policy::read_main(store, &ctx.agent, withdrawal.owner, withdrawal.ledger)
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
        .prepare_main_withdrawal(withdrawal, &funds)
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
    store
        .finish_main_attempt(&withdrawal.id, result.is_ok())
        .map_err(|error| {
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
            ensure!(transfer_expired(&transfer, now_ts()), "ledger transfer has not expired");
            ensure!(!evidence.trim().is_empty(), "verified absence requires ledger evidence");
        }
    }
    store.resolve_main_withdrawal(&withdrawal.id, resolution)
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

fn transfer_expired(send: &IcpSend, now: i64) -> bool {
    let now = (now.max(0) as u64).saturating_mul(1_000_000_000);
    now > send.created_at_time_nanos.saturating_add(LEDGER_EXPIRY_NANOS)
}

/// Releases an expired send only if the balance, the journal and the indexed credits agree.
async fn unchanged_balance<A: PipelineAgent>(
    agent: &A,
    history: &dyn LedgerHistoryBackend,
    store: &SqliteWalStore,
    withdrawal: &MainWithdrawal,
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
    let before = store.main_obligations(owner, ledger)?;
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
    Ok(transfers.is_empty() && store.main_obligations(owner, ledger)? == before)
}

/// Checks both time boundaries before treating an indexed transfer window as complete.
async fn transfer_evidence<F: Future<Output = Result<Vec<AccountEntry>, String>> + Send>(
    history: impl Fn(Option<u64>) -> F + Send,
    withdrawal: &MainWithdrawal,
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
            if entry.created_at.is_none() && is_default_account(&tx.from, withdrawal.owner) && tx.amount == send.amount
            {
                complete = false;
            }
            if matches_main_withdrawal(withdrawal.owner, send, &tx, entry.created_at) {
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
                    evidence: format!("indexed Main account covers {start} through {end}"),
                }));
            }
        }
    }
    Ok(None)
}

/// Rechecks a saved Main withdrawal while the ledger can still identify its exact transfer.
pub(crate) async fn recover(ctx: &PipelineContext, store: &SqliteWalStore) -> anyhow::Result<()> {
    for withdrawal in store.pending_main_withdrawals()? {
        if withdrawal.owner != ctx.config.liquidator_principal
            || withdrawal.lending != ctx.config.lending_canister
            || withdrawal.network != ctx.config.ic_url
            || now_ts().saturating_sub(withdrawal.created_at) < RECOVERY_DELAY_SECS
        {
            continue;
        }
        if let Some(approval) = &withdrawal.approval {
            use ic_agent::agent::RequestStatusResponse;
            store.mark_main_withdrawal_checked(&withdrawal.id)?;
            let status = tokio::time::timeout(
                SUBMIT_TIMEOUT,
                ctx.agent.read_ingress_status(withdrawal.ledger, &approval.id),
            )
            .await;
            let charged = match status {
                Ok(Ok(RequestStatusResponse::Rejected(_))) => false,
                Ok(Ok(RequestStatusResponse::Replied(reply))) => {
                    use icrc_ledger_types::icrc2::approve::ApproveError;
                    !matches!(candid::decode_one::<Result<Nat, ApproveError>>(&reply.arg), Ok(Err(_)))
                }
                Ok(Ok(RequestStatusResponse::Received | RequestStatusResponse::Processing)) => break,
                _ if !approval.expired(now_ts()) => break,
                _ => true,
            };
            store.finish_main_attempt(&withdrawal.id, charged)?;
            break;
        }
        let Some(prepared) = withdrawal.prepared.as_ref() else {
            continue;
        };
        let sender = sender(ctx, store, &withdrawal.id);
        store.mark_main_withdrawal_checked(&withdrawal.id)?;
        if now_ts().saturating_sub(withdrawal.created_at) > sender.open_window_secs(prepared) {
            let send = IcpSend::from_prepared(prepared).map_err(anyhow::Error::msg)?;
            let evidence = async {
                let history = IndexLedgerHistory::new(ctx.agent.clone());
                let page = |before| history.evidence_page(withdrawal.ledger, withdrawal.owner.into(), before, 100);
                if let Some(proof) = transfer_evidence(page, &withdrawal, &send)
                    .await
                    .map_err(anyhow::Error::msg)?
                {
                    return Ok::<_, anyhow::Error>(Some(proof));
                }
                let history = IndexLedgerHistory::new(ctx.agent.clone());
                let unchanged = unchanged_balance(ctx.agent.as_ref(), &history, store, &withdrawal, &send).await?;
                Ok(unchanged.then(|| MainWithdrawalResolution::Absent {
                    evidence: "expired transfer, unchanged Main balance and no intervening transfers".into(),
                }))
            };
            match tokio::time::timeout(SUBMIT_TIMEOUT, evidence).await {
                Ok(Ok(Some(proof))) => store.resolve_main_withdrawal(&withdrawal.id, proof)?,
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
    let store = SqliteWalStore::new(&ctx.config.db_path)?;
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
    store.record_topup_at(
        ledger,
        block,
        &entry.amount,
        (entry.timestamp_nanos.unwrap_or_default() / 1_000_000_000) as i64,
    )
}

#[cfg(test)]
#[path = "tests/main_wallet.rs"]
mod tests;
