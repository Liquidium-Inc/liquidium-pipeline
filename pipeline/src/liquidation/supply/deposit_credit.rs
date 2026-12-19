//! Matches a funded pool subaccount's sweep with its Lending deposit credit.
use candid::{
    Encode, Principal,
    types::value::{IDLArgs, IDLValue},
};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::{AccountEntry, LedgerHistoryBackend},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;

use super::{SupplyOperation, SupplyOperations};
use crate::{
    liquidation::ledger_party_utils::{is_default_account, is_ledger_account},
    persistance::supply_records::HoldingScope,
};

const LEDGER_HISTORY_PAGE_SIZE: u64 = 100;
const EVENT_PAGE_SIZE: u64 = 1_000;

pub(super) struct LendingEvent {
    pub(super) id: u128,
    pub(super) timestamp: Option<u64>,
    pub(super) liquidation_scope: Option<(u128, HoldingScope)>,
    pub(super) share_credit: Option<ShareCredit>,
    deposit_credit: Option<DepositCredit>,
}

pub(super) struct ShareCredit {
    pub id: u128,
    pub profile: Principal,
    pub pool: Principal,
    pub shares: candid::Nat,
    pub native: candid::Nat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DepositOutcome {
    Confirmed,
    Rejected,
}

struct DepositCredit {
    outcome: DepositOutcome,
    pool: Principal,
    profile: Principal,
    sweep: String,
}

impl LendingEvent {
    pub(super) fn deposit_outcome(&self, pool: Principal, profile: Principal, sweep: &str) -> Option<DepositOutcome> {
        self.deposit_credit
            .as_ref()
            .filter(|credit| credit.pool == pool && credit.profile == profile && credit.sweep == sweep)
            .map(|credit| credit.outcome)
    }
}

fn field<'a>(value: &'a IDLValue, name: &str) -> Option<&'a IDLValue> {
    field_id(value, candid::idl_hash(name))
}

fn field_id(value: &IDLValue, id: u32) -> Option<&IDLValue> {
    let IDLValue::Record(fields) = value else { return None };
    fields
        .iter()
        .find(|field| field.id.get_id() == id)
        .map(|field| &field.val)
}

fn decode_share_credit(event: &IDLValue) -> Option<ShareCredit> {
    let IDLValue::Variant(variant) = field(event, "event_type")? else {
        return None;
    };
    if variant.0.id.get_id() != candid::idl_hash("LiquidationSharesCredited") {
        return None;
    }
    let credit = &variant.0.val;
    let IDLValue::Principal(profile) = field(event, "user")? else {
        return None;
    };
    let IDLValue::Principal(pool) = field(credit, "pool")? else {
        return None;
    };
    let IDLValue::Nat(id) = field(credit, "liquidation_id")? else {
        return None;
    };
    let IDLValue::Nat(shares) = field(credit, "supply_shares")? else {
        return None;
    };
    let IDLValue::Nat(native) = field(credit, "value_native")? else {
        return None;
    };
    Some(ShareCredit {
        id: u128::try_from(&id.0).ok()?,
        pool: *pool,
        profile: *profile,
        shares: shares.clone(),
        native: native.clone(),
    })
}

fn decode_deposit_credit(event: &IDLValue) -> Option<DepositCredit> {
    let IDLValue::Variant(variant) = field(event, "event_type")? else {
        return None;
    };
    let credit = &variant.0;
    let outcome = match credit.id.get_id() {
        id if id == candid::idl_hash("DepositConfirmed") => DepositOutcome::Confirmed,
        id if id == candid::idl_hash("DepositRejected") => DepositOutcome::Rejected,
        _ => return None,
    };
    let IDLValue::Principal(pool) = field(&credit.val, "pool")? else {
        return None;
    };
    let details = field(&credit.val, "details")?;
    let (IDLValue::Principal(profile), IDLValue::Text(sweep)) = (field(details, "receiver")?, field(details, "txid")?)
    else {
        return None;
    };
    Some(DepositCredit {
        outcome,
        pool: *pool,
        profile: *profile,
        sweep: sweep.clone(),
    })
}

fn optional_profile(value: Option<&IDLValue>) -> Option<Option<Principal>> {
    match value? {
        IDLValue::Opt(value) => match value.as_ref() {
            IDLValue::Principal(profile) => Some(Some(*profile)),
            _ => None,
        },
        IDLValue::None | IDLValue::Null => Some(None),
        _ => None,
    }
}

fn decode_liquidation_scope(event: &IDLValue) -> Option<(u128, HoldingScope)> {
    let IDLValue::Variant(variant) = field(event, "event_type")? else {
        return None;
    };
    let executed = &variant.0;
    if executed.id.get_id() != candid::idl_hash("LiquidationExecuted") {
        return None;
    }
    let request = field(&executed.val, "request")?;
    let result = field(&executed.val, "result")?;
    let (IDLValue::Nat(id), IDLValue::Principal(pool)) = (field(result, "id")?, field(request, "collateral_pool_id")?)
    else {
        return None;
    };
    let profile = optional_profile(field(result, "collateral_share_receiver"))?
        .or(optional_profile(field(request, "collateral_share_receiver"))?);
    let scope = profile.map_or(HoldingScope::NoShares, |profile| HoldingScope::Shares {
        pool: *pool,
        profile,
    });
    Some((u128::try_from(&id.0).ok()?, scope))
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
pub(super) struct SweepScan {
    pub(super) before: Option<u64>,
    candidate: Option<u64>,
}

impl SupplyOperation {
    /// Keeps the earliest debit seen while walking backwards to the original funding block.
    pub(super) fn scan_deposit_page(
        &mut self,
        entries: &[AccountEntry],
        account: Account,
        funding: u64,
    ) -> Result<(), String> {
        let mut scan = self.sweep_scan;
        // Requires the previous boundary again in case a replacement index is behind.
        let entries = match (scan.before, entries.split_first()) {
            (None, _) => entries,
            (Some(before), Some((first, rest))) if first.index == before => rest,
            _ => return Err("missing deposit history boundary".into()),
        };
        for entry in entries {
            if scan.before.is_some_and(|before| entry.index >= before) {
                return Err("deposit history did not move backwards".into());
            }
            let transfer = entry.transfer.as_ref().map(|(transfer, _)| transfer);
            if entry.index <= funding {
                if entry.index == funding && transfer.is_some_and(|tx| is_ledger_account(&tx.to, account)) {
                    self.deposit_sweep = scan.candidate;
                }
                self.sweep_scan = SweepScan::default();
                return Ok(());
            }
            scan.before = Some(entry.index);
            if let Some(tx) = transfer {
                if is_ledger_account(&tx.from, account) {
                    scan.candidate = is_default_account(&tx.to, account.owner).then_some(entry.index);
                }
            } else if entry.debit_only() || entry.other.is_none() {
                scan.candidate = None;
            }
        }
        self.sweep_scan = if entries.is_empty() { SweepScan::default() } else { scan };
        Ok(())
    }

    /// Advances the cursor only through a replicated event page.
    pub(super) fn match_credit(
        &mut self,
        events: &[LendingEvent],
        profile: Principal,
        sweep: u64,
    ) -> Result<Option<(DepositOutcome, u128)>, String> {
        let sweep = sweep.to_string();
        for event in events {
            if let Some(outcome) = event.deposit_outcome(self.request.pool, profile, &sweep) {
                return Ok(Some((outcome, event.id)));
            }
            self.credit_event_cursor = Some(event.id.checked_add(1).ok_or("Lending event id overflow")?);
        }
        Ok(None)
    }
}

impl SupplyOperations {
    /// Uses a query only to estimate where to begin looking for evidence.
    pub(super) async fn event_hints(
        &self,
        lending: Principal,
        start: u128,
        limit: u64,
    ) -> Result<Vec<LendingEvent>, String> {
        let arg = Encode!(&candid::Nat::from(start), &limit).map_err(|error| error.to_string())?;
        let bytes = self.ctx.agent.call_query_raw(&lending, "list_events", arg).await?;
        decode_event_page(&bytes)
    }

    pub(super) async fn lending_event_page(
        &self,
        lending: Principal,
        start: u128,
        limit: u64,
    ) -> Result<Vec<LendingEvent>, String> {
        let arg = Encode!(&candid::Nat::from(start), &limit).map_err(|error| error.to_string())?;
        let bytes = self.ctx.agent.call_update_raw(&lending, "list_events", arg).await?;
        decode_event_page(&bytes)
    }

    /// Finds the first event near the operation's start in the sparse, ordered Lending log.
    pub(super) async fn first_verified_event(&self, lending: Principal, earliest: u64) -> Result<u128, String> {
        let start = first_event_at_or_after(|offset| async move {
            let page = self.event_hints(lending, offset, 1).await?;
            Ok(page
                .first()
                .and_then(|event| event.timestamp.filter(|at| *at < earliest).map(|_| event.id)))
        })
        .await?;
        let Some(previous) = start.checked_sub(1) else {
            return Ok(0);
        };
        let page = self.lending_event_page(lending, previous, 1).await?;
        Ok(
            if page
                .first()
                .is_some_and(|event| event.id == previous && event.timestamp.is_some_and(|at| at < earliest))
            {
                start
            } else {
                0
            },
        )
    }

    /// Matches the funded subaccount's sweep to Lending's confirmation or rejection.
    pub(super) async fn find_deposit_outcome(
        &self,
        operation: &mut SupplyOperation,
        profile: Principal,
        funding_receipt: &str,
        subaccount: &[u8],
    ) -> Result<Option<(DepositOutcome, u128)>, String> {
        let Some(ChainToken::Icp { ledger, .. }) = &operation.token else {
            return Err("missing supply deposit ledger".into());
        };
        let pool = operation.request.pool;
        let Some(sweep) = operation.deposit_sweep else {
            let funding = super::ledger_block(funding_receipt).map_err(|error| error.to_string())?;
            let account = Account {
                owner: pool,
                subaccount: Some(subaccount.try_into().map_err(|_| "invalid deposit subaccount")?),
            };
            let page = self
                .history
                .replicated_page(
                    *ledger,
                    account,
                    operation.sweep_scan.before.map(|id| id.saturating_add(1)),
                    LEDGER_HISTORY_PAGE_SIZE,
                )
                .await?;
            operation.scan_deposit_page(&page, account, funding)?;
            return Ok(None);
        };
        let Some(cursor) = operation.credit_event_cursor else {
            let earliest = operation.created_at.saturating_sub(super::OPERATION_REVIEW_SECS).max(0) as u64;
            operation.credit_event_cursor =
                Some(self.first_verified_event(operation.lending_canister, earliest).await?);
            return Ok(None);
        };
        let events = self
            .lending_event_page(operation.lending_canister, cursor, EVENT_PAGE_SIZE)
            .await?;
        operation.match_credit(&events, profile, sweep)
    }
}

/// Finds the first possible recent ID using the first older event at or after each probe.
pub(crate) async fn first_event_at_or_after<F, Fut>(before: F) -> Result<u128, String>
where
    F: Fn(u128) -> Fut,
    Fut: Future<Output = Result<Option<u128>, String>>,
{
    let Some(oldest) = before(0).await? else { return Ok(0) };
    let mut low = oldest.checked_add(1).ok_or("Lending event id overflow")?;
    let mut high = low.saturating_mul(2);
    while let Some(old) = before(high).await? {
        low = old.checked_add(1).ok_or("Lending event id overflow")?;
        high = low.saturating_mul(2);
    }
    while low < high {
        let middle = low + (high - low) / 2;
        match before(middle).await? {
            Some(old) => low = old.checked_add(1).ok_or("Lending event id overflow")?,
            None => high = middle,
        }
    }
    Ok(low)
}

pub(super) fn decode_event_page(bytes: &[u8]) -> Result<Vec<LendingEvent>, String> {
    let args = IDLArgs::from_bytes(bytes).map_err(|error| error.to_string())?;
    let [IDLValue::Vec(events)] = args.args.as_slice() else {
        return Err("invalid Lending event page".into());
    };
    events
        .iter()
        .map(|entry| {
            let Some(IDLValue::Nat(id)) = field_id(entry, 0) else {
                return Err("missing Lending event id".into());
            };
            let id = u128::try_from(&id.0).map_err(|_| "Lending event id out of range")?;
            let event = field_id(entry, 1).ok_or("missing Lending event")?;
            let timestamp = match field(event, "timestamp") {
                Some(IDLValue::Nat64(timestamp)) => Some(*timestamp),
                _ => None,
            };
            Ok(LendingEvent {
                id,
                timestamp,
                liquidation_scope: decode_liquidation_scope(event),
                share_credit: decode_share_credit(event),
                deposit_credit: decode_deposit_credit(event),
            })
        })
        .collect()
}
