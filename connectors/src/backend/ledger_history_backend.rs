//! Reads the newest transactions of an account from the index canister of a ledger.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use candid::{CandidType, Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use serde::Deserialize;

use super::bridge_backend::{IndexRead, account_transactions, account_transactions_page, ledger_index};
use crate::pipeline_agent::PipelineAgent;

/// The ICP ledger and its index canister. The ICP ledger does not give its index (no ICRC-106).
pub const ICP_LEDGER: &str = "ryjl3-tyaaa-aaaaa-aaaba-cai";
const ICP_INDEX: &str = "qhbym-qaaaa-aaaaa-aaafq-cai";

/// One side of a transfer. The ICP index gives an account identifier, the other indexes give an account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LedgerParty {
    Account(Account),
    /// The account identifier of the ICP ledger, as hex text.
    AccountId(String),
}

/// One transfer from an index canister, in the same form for every ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerTransfer {
    pub index: u64,
    pub from: LedgerParty,
    pub to: LedgerParty,
    pub amount: Nat,
    pub memo: Option<Vec<u8>>,
    /// The time of the block in nanoseconds, when the index gives it.
    pub timestamp_nanos: Option<u64>,
}

#[derive(Debug, Clone)]
pub enum OtherMovement {
    Credit(LedgerParty, Nat),
    Debit(LedgerParty, Option<Nat>),
}

#[derive(Debug, Clone)]
pub struct AccountEntry {
    /// Records the ledger block time independently of the sender's creation time.
    pub timestamp_nanos: Option<u64>,
    pub created_at: Option<u64>,
    pub other: Option<OtherMovement>,
    pub index: u64,
    pub transfer: Option<(LedgerTransfer, Option<Nat>)>,
}

impl AccountEntry {
    pub fn debit_only(&self) -> bool {
        matches!(self.other, Some(OtherMovement::Debit(..))) && self.transfer.is_none()
    }
}

#[mockall::automock]
#[async_trait]
pub trait LedgerHistoryBackend: Send + Sync {
    /// Reads one replicated page to verify a positive match even if the index is behind.
    async fn replicated_page(
        &self,
        ledger: Principal,
        account: Account,
        before: Option<u64>,
        limit: u64,
    ) -> Result<Vec<AccountEntry>, String>;

    /// Returns the transfers among the newest `max_results` transactions of `account`, newest first.
    async fn recent_transfers(
        &self,
        ledger: Principal,
        account: Account,
        max_results: u64,
    ) -> Result<Vec<LedgerTransfer>, String>;
    /// Returns all transfers since the cutoff or fails if the index cannot prove coverage.
    async fn verified_transfers_since(
        &self,
        ledger: Principal,
        account: Account,
        since_nanos: u64,
    ) -> Result<Vec<LedgerTransfer>, String>;

    /// Returns the index of the newest transaction of `account`, of any kind, or 0 when it has none.
    async fn newest_index(&self, ledger: Principal, account: Account) -> Result<u64, String>;
}

/// Reads the history from the index canisters, and keeps the index canister of each ledger.
pub struct IndexLedgerHistory<A: PipelineAgent> {
    agent: Arc<A>,
    index_by_ledger: Mutex<HashMap<Principal, Principal>>,
}

/// Keeps one replicated index for a complete account history scan.
pub struct ReplicatedPages<'a, A: PipelineAgent> {
    history: &'a IndexLedgerHistory<A>,
    index: Principal,
    account: Account,
}

impl<A: PipelineAgent> ReplicatedPages<'_, A> {
    pub async fn page(&self, before: Option<u64>, limit: u64) -> Result<Vec<AccountEntry>, String> {
        self.history
            .account_page(self.index, self.account, before, limit, IndexRead::Replicated)
            .await
    }
}

impl<A: PipelineAgent> IndexLedgerHistory<A> {
    pub fn new(agent: Arc<A>) -> Self {
        Self {
            agent,
            index_by_ledger: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the index that supplies the account history for this ledger.
    pub async fn index_of(&self, ledger: Principal) -> Result<Principal, String> {
        if is_icp_ledger(ledger) {
            return Ok(Principal::from_text(ICP_INDEX).expect("ICP index principal"));
        }
        if let Some(index) = self.index_by_ledger.lock().expect("index cache").get(&ledger) {
            return Ok(*index);
        }
        let index = ledger_index(self.agent.as_ref(), ledger).await?;
        self.index_by_ledger.lock().expect("index cache").insert(ledger, index);
        Ok(index)
    }

    /// Reads a bounded, contiguous window including mints and transfers with their ledger indices.
    pub async fn verified_entries_since(
        &self,
        ledger: Principal,
        account: Account,
        since_nanos: u64,
    ) -> Result<Vec<AccountEntry>, String> {
        self.verified_window(ledger, account, since_nanos, |entry| Ok(Some(entry)))
            .await
    }

    /// Stops at the first movement the caller cannot classify.
    async fn verified_window<T>(
        &self,
        ledger: Principal,
        account: Account,
        since_nanos: u64,
        select: impl Fn(AccountEntry) -> Result<Option<T>, String>,
    ) -> Result<Vec<T>, String> {
        let index = self.ensure_synced(ledger).await?;
        let mut entries = Vec::new();
        let mut before = None;
        let mut previous_time = u64::MAX;
        for _ in 0..10 {
            let page = self
                .account_page(index, account, before, 100, IndexRead::Replicated)
                .await?;
            if page.is_empty() {
                return Ok(entries);
            }
            for entry in page {
                if before.is_some_and(|cursor| entry.index >= cursor) {
                    return Err("account history did not advance".into());
                }
                before = Some(entry.index);
                let at = entry.timestamp_nanos.ok_or("missing block time")?;
                if at == 0 || at > previous_time {
                    return Err("account history is out of order".into());
                }
                if at < since_nanos {
                    return Ok(entries);
                }
                previous_time = at;
                if let Some(item) = select(entry)? {
                    entries.push(item);
                }
            }
        }
        Err("account history exceeds the verification window".into())
    }

    /// Pins the index for this scan so a lagging replacement cannot hide a debit between pages.
    pub async fn replicated_pages(
        &self,
        ledger: Principal,
        account: Account,
    ) -> Result<ReplicatedPages<'_, A>, String> {
        Ok(ReplicatedPages {
            history: self,
            index: self.replicated_index(ledger).await?,
            account,
        })
    }

    async fn replicated_index(&self, ledger: Principal) -> Result<Principal, String> {
        if is_icp_ledger(ledger) {
            return Ok(Principal::from_text(ICP_INDEX).expect("ICP index principal"));
        }
        IndexRead::Replicated.ledger_index(self.agent.as_ref(), ledger).await
    }

    /// Checks that the account index covers the ledger tip observed after a balance read.
    async fn ensure_synced(&self, ledger: Principal) -> Result<Principal, String> {
        let index = self.replicated_index(ledger).await?;
        let status_args = Encode!().map_err(|error| error.to_string())?;
        let caught_up = if is_icp_ledger(ledger) {
            let args = Encode!(&IcpBlockRange { start: 0, length: 0 }).map_err(|error| error.to_string())?;
            let tip: IcpLedgerTip = self.agent.call_update(&ledger, "query_blocks", args).await?;
            let status: IcpIndexStatus = self.agent.call_update(&index, "status", status_args).await?;
            status.num_blocks_synced >= tip.chain_length
        } else {
            #[derive(CandidType)]
            struct Range {
                start: Nat,
                length: Nat,
            }
            let ranges = vec![Range {
                start: Nat::default(),
                length: Nat::default(),
            }];
            let args = Encode!(&ranges).map_err(|error| error.to_string())?;
            let tip: LedgerTip = self.agent.call_update(&ledger, "icrc3_get_blocks", args).await?;
            let status: IndexStatus = self.agent.call_update(&index, "status", status_args).await?;
            status.num_blocks_synced >= tip.log_length
        };
        if !caught_up {
            return Err(format!("index has not caught up with ledger {ledger}"));
        }
        Ok(index)
    }

    async fn icp_transactions(
        &self,
        read: IndexRead,
        account: Account,
        before: Option<u64>,
        max_results: u64,
    ) -> Result<Vec<IcpIndexedTransaction>, String> {
        let request = IcpAccountTransactionsArgs {
            account,
            start: before.map(Nat::from),
            max_results: Nat::from(max_results),
        };
        let arg = Encode!(&request).map_err(|error| error.to_string())?;
        let index = Principal::from_text(ICP_INDEX).expect("ICP index principal");
        let answer: Result<IcpAccountTransactions, IcpIndexError> = read
            .call(self.agent.as_ref(), &index, "get_account_transactions", arg)
            .await?;
        Ok(answer
            .map_err(|error| format!("ICP index did not list {account}: {}", error.message))?
            .transactions)
    }
}

#[derive(CandidType)]
struct IcpBlockRange {
    start: u64,
    length: u64,
}

#[derive(CandidType, Deserialize)]
struct IcpLedgerTip {
    chain_length: u64,
}

#[derive(CandidType, Deserialize)]
struct IcpIndexStatus {
    num_blocks_synced: u64,
}

#[derive(CandidType, Deserialize)]
struct LedgerTip {
    log_length: Nat,
}

#[derive(CandidType, Deserialize)]
struct IndexStatus {
    num_blocks_synced: Nat,
}

fn is_icp_ledger(ledger: Principal) -> bool {
    ledger.to_text() == ICP_LEDGER
}

#[derive(CandidType)]
struct IcpAccountTransactionsArgs {
    account: Account,
    start: Option<Nat>,
    max_results: Nat,
}

#[derive(CandidType, Deserialize)]
struct IcpIndexError {
    message: String,
}

#[derive(CandidType, Deserialize)]
struct IcpAccountTransactions {
    transactions: Vec<IcpIndexedTransaction>,
}

#[derive(CandidType, Deserialize)]
struct IcpIndexedTransaction {
    id: u64,
    transaction: IcpTransaction,
}

#[derive(CandidType, Deserialize)]
struct IcpTransaction {
    icrc1_memo: Option<Vec<u8>>,
    created_at_time: Option<IcpTimeStamp>,
    operation: IcpOperation,
    timestamp: Option<IcpTimeStamp>,
}

#[derive(CandidType, Deserialize)]
struct IcpTimeStamp {
    timestamp_nanos: u64,
}

#[derive(CandidType, Deserialize)]
struct IcpTokens {
    e8s: u64,
}

/// Decodes the fields needed to replay changes to one ICP account.
#[derive(CandidType, Deserialize)]
enum IcpOperation {
    Approve {
        from: String,
        fee: IcpTokens,
    },
    Burn {
        from: String,
        amount: IcpTokens,
    },
    Mint {
        to: String,
        amount: IcpTokens,
    },
    Transfer {
        to: String,
        from: String,
        amount: IcpTokens,
        fee: Option<IcpTokens>,
    },
}

impl<A: PipelineAgent> IndexLedgerHistory<A> {
    /// Returns every account entry so skipped transaction kinds cannot hide balance changes.
    pub async fn evidence_page(
        &self,
        ledger: Principal,
        account: Account,
        before: Option<u64>,
        limit: u64,
    ) -> Result<Vec<AccountEntry>, String> {
        let index = self.index_of(ledger).await?;
        self.account_page(index, account, before, limit, IndexRead::Query).await
    }

    async fn account_page(
        &self,
        index: Principal,
        account: Account,
        before: Option<u64>,
        limit: u64,
        read: IndexRead,
    ) -> Result<Vec<AccountEntry>, String> {
        if index.to_text() == ICP_INDEX {
            let entries = self.icp_transactions(read, account, before, limit).await?;
            return Ok(entries
                .into_iter()
                .map(|entry| {
                    let timestamp_nanos = entry.transaction.timestamp.map(|time| time.timestamp_nanos);
                    let other = match &entry.transaction.operation {
                        IcpOperation::Approve { from, fee: amount } | IcpOperation::Burn { from, amount } => {
                            Some(OtherMovement::Debit(LedgerParty::AccountId(from.clone()), Some(amount.e8s.into())))
                        }
                        IcpOperation::Mint { to, amount } => {
                            Some(OtherMovement::Credit(LedgerParty::AccountId(to.clone()), amount.e8s.into()))
                        }
                        IcpOperation::Transfer { .. } => None,
                    };
                    let transfer = match entry.transaction.operation {
                        IcpOperation::Transfer { to, from, amount, fee } => Some((
                            LedgerTransfer {
                                index: entry.id,
                                from: LedgerParty::AccountId(from),
                                to: LedgerParty::AccountId(to),
                                amount: Nat::from(amount.e8s),
                                memo: entry.transaction.icrc1_memo,
                                timestamp_nanos,
                            },
                            fee.map(|fee| Nat::from(fee.e8s)),
                        )),
                        _ => None,
                    };
                    AccountEntry {
                        timestamp_nanos,
                        created_at: entry.transaction.created_at_time.map(|time| time.timestamp_nanos),
                        other,
                        index: entry.id,
                        transfer,
                    }
                })
                .collect());
        }
        let entries = account_transactions_page(self.agent.as_ref(), index, &account, before, limit, read).await?;
        Ok(entries
            .into_iter()
            .map(|(index, tx)| {
                let created_at = tx.transfer.as_ref().and_then(|item| item.created_at_time);
                let transfer = tx.transfer.map(|item| {
                    (
                        LedgerTransfer {
                            index,
                            from: LedgerParty::Account(item.from),
                            to: LedgerParty::Account(item.to),
                            amount: item.amount,
                            memo: item.memo.map(|memo| memo.0.into_vec()),
                            timestamp_nanos: Some(tx.timestamp),
                        },
                        item.fee,
                    )
                });
                let other = match (tx.mint, tx.burn, tx.approve) {
                    (Some(mint), None, None) => Some(OtherMovement::Credit(LedgerParty::Account(mint.to), mint.amount)),
                    (None, Some(burn), None) => Some(OtherMovement::Debit(LedgerParty::Account(burn.from), Some(burn.amount))),
                    (None, None, Some(approval)) => Some(OtherMovement::Debit(LedgerParty::Account(approval.from), approval.fee)),
                    _ => None,
                };
                AccountEntry {
                    timestamp_nanos: Some(tx.timestamp),
                    index,
                    transfer,
                    other,
                    created_at,
                }
            })
            .collect())
    }

    /// Reads the transfer and its creation time from a replicated index response.
    pub async fn transfer_at(
        &self,
        ledger: Principal,
        account: Account,
        block: u64,
    ) -> Result<Option<(LedgerTransfer, Option<u64>)>, String> {
        let before = block.checked_add(1).ok_or("invalid ledger block index")?;
        Ok(self
            .replicated_page(ledger, account, Some(before), 1)
            .await?
            .into_iter()
            .find(|entry| entry.index == block)
            .and_then(|entry| entry.transfer.map(|(transfer, _)| (transfer, entry.created_at))))
    }

    /// Returns transfers before the given block, newest first.
    pub async fn transfers_before(
        &self,
        ledger: Principal,
        account: Account,
        before: Option<u64>,
        max_results: u64,
    ) -> Result<Vec<LedgerTransfer>, String> {
        Ok(self
            .transfer_page(ledger, account, before, max_results)
            .await?
            .into_iter()
            .map(|(transfer, _)| transfer)
            .collect())
    }

    async fn transfer_page(
        &self,
        ledger: Principal,
        account: Account,
        before: Option<u64>,
        max_results: u64,
    ) -> Result<Vec<(LedgerTransfer, Option<u64>)>, String> {
        Ok(self
            .evidence_page(ledger, account, before, max_results)
            .await?
            .into_iter()
            .filter_map(|entry| entry.transfer.map(|(transfer, _)| (transfer, entry.created_at)))
            .collect())
    }
}

#[async_trait]
impl<A: PipelineAgent> LedgerHistoryBackend for IndexLedgerHistory<A> {
    async fn replicated_page(
        &self,
        ledger: Principal,
        account: Account,
        before: Option<u64>,
        limit: u64,
    ) -> Result<Vec<AccountEntry>, String> {
        self.replicated_pages(ledger, account).await?.page(before, limit).await
    }

    async fn recent_transfers(
        &self,
        ledger: Principal,
        account: Account,
        max_results: u64,
    ) -> Result<Vec<LedgerTransfer>, String> {
        self.transfers_before(ledger, account, None, max_results).await
    }

    async fn verified_transfers_since(
        &self,
        ledger: Principal,
        account: Account,
        since_nanos: u64,
    ) -> Result<Vec<LedgerTransfer>, String> {
        self.verified_window(ledger, account, since_nanos, |entry| {
            if entry.debit_only() {
                return Ok(None);
            }
            let (transfer, _) = entry.transfer.ok_or("unidentified account movement")?;
            Ok(Some(transfer))
        })
        .await
    }

    async fn newest_index(&self, ledger: Principal, account: Account) -> Result<u64, String> {
        if is_icp_ledger(ledger) {
            let transactions = self.icp_transactions(IndexRead::Query, account, None, 1).await?;
            return Ok(transactions.iter().map(|entry| entry.id).max().unwrap_or(0));
        }
        let index = self.index_of(ledger).await?;
        let transactions = account_transactions(self.agent.as_ref(), index, &account, 1).await?;
        Ok(transactions.iter().map(|(id, _)| *id).max().unwrap_or(0))
    }
}

#[cfg(test)]
#[path = "tests/ledger_history.rs"]
mod tests;
