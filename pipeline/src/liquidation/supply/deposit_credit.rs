//! Matches a funded pool subaccount's sweep with its Lending deposit credit.
use candid::{
    Encode, Principal,
    types::value::{IDLArgs, IDLValue},
};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::{LedgerHistoryBackend, LedgerTransfer},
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
const EVENT_PAGES_PER_STEP: usize = 4;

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

struct DepositCredit {
    amount: Option<candid::Nat>,
    pool: Principal,
    profile: Principal,
    sweep: String,
}

impl LendingEvent {
    pub(super) fn confirms_deposit(&self, pool: Principal, profile: Principal, sweep: &str) -> bool {
        self.deposit_credit
            .as_ref()
            .is_some_and(|credit| credit.pool == pool && credit.profile == profile && credit.sweep == sweep)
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
    if credit.id.get_id() != candid::idl_hash("DepositConfirmed") {
        return None;
    }
    let IDLValue::Principal(pool) = field(&credit.val, "pool")? else {
        return None;
    };
    let details = field(&credit.val, "details")?;
    let (IDLValue::Principal(profile), IDLValue::Text(sweep)) = (field(details, "receiver")?, field(details, "txid")?)
    else {
        return None;
    };
    Some(DepositCredit {
        amount: match field(details, "amount") {
            Some(IDLValue::Nat(amount)) => Some(amount.clone()),
            _ => None,
        },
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

/// Finds the first spend of the funded subaccount when it swept into the pool's treasury.
pub(super) fn deposit_sweep(transfers: &[LedgerTransfer], account: Account, funding: u64) -> Option<u64> {
    if !transfers
        .iter()
        .any(|entry| entry.index == funding && is_ledger_account(&entry.to, account))
    {
        return None;
    }
    let first_spend = transfers
        .iter()
        .filter(|entry| entry.index > funding && is_ledger_account(&entry.from, account))
        .min_by_key(|entry| entry.index)?;
    is_default_account(&first_spend.to, account.owner).then_some(first_spend.index)
}

impl SupplyOperations {
    pub(super) async fn lending_event_page(
        &self,
        lending: Principal,
        start: u128,
        limit: u64,
    ) -> Result<Vec<LendingEvent>, String> {
        let arg = Encode!(&candid::Nat::from(start), &limit).map_err(|error| error.to_string())?;
        let bytes = self.ctx.agent.call_query_raw(&lending, "list_events", arg).await?;
        decode_event_page(&bytes)
    }

    /// Finds the first event near the operation's start in the sparse, ordered Lending log.
    async fn first_credit_event(&self, operation: &SupplyOperation) -> Result<u128, String> {
        let earliest = operation.created_at.saturating_sub(super::OPERATION_REVIEW_SECS).max(0) as u64;
        let before = |start| async move {
            let page = self.lending_event_page(operation.lending_canister, start, 1).await?;
            Ok::<_, String>(page.first().and_then(|event| {
                event
                    .timestamp
                    .filter(|timestamp| *timestamp < earliest)
                    .map(|_| event.id)
            }))
        };
        first_event_at_or_after(before).await
    }

    /// Matches the funded subaccount's ledger sweep to Lending's recorded credit.
    pub(super) async fn find_deposit_credit(
        &self,
        operation: &mut SupplyOperation,
        profile: Principal,
        funding_receipt: &str,
        subaccount: &[u8],
    ) -> Result<bool, String> {
        let Some(ChainToken::Icp { ledger, .. }) = &operation.token else {
            return Err("missing supply deposit ledger".into());
        };
        let pool = operation.request.pool;
        if operation.deposit_sweep.is_none() {
            let funding = super::ledger_block(funding_receipt).map_err(|error| error.to_string())?;
            let account = Account {
                owner: pool,
                subaccount: Some(subaccount.try_into().map_err(|_| "invalid deposit subaccount")?),
            };
            let transfers = self
                .history
                .recent_transfers(*ledger, account, LEDGER_HISTORY_PAGE_SIZE)
                .await?;
            operation.deposit_sweep = deposit_sweep(&transfers, account, funding);
        }
        let Some(sweep) = operation.deposit_sweep else {
            return Ok(false);
        };
        let sweep = sweep.to_string();
        let Some(mut cursor) = operation.credit_event_cursor else {
            operation.credit_event_cursor = Some(self.first_credit_event(operation).await?);
            return Ok(false);
        };
        for _ in 0..EVENT_PAGES_PER_STEP {
            let events = self
                .lending_event_page(operation.lending_canister, cursor, EVENT_PAGE_SIZE)
                .await?;
            for event in &events {
                if event.confirms_deposit(pool, profile, &sweep) {
                    use crate::liquidation::share_position_adapter::SharePositions;
                    let amount = event
                        .deposit_credit
                        .as_ref()
                        .and_then(|credit| credit.amount.clone())
                        .ok_or("deposit event has no credited amount")?;
                    let position = self.positions.confirmed_position(profile, pool, *ledger).await?;
                    let index = position.normalized_lending_index().ok_or("missing lending index")?;
                    let shares = amount * liquidium_pipeline_core::ray_math::RAY / index;
                    operation.deposit_credit = Some((profile, operation.deposit_sweep.unwrap(), shares));
                    return Ok(true);
                }
                cursor = event.id.checked_add(1).ok_or("Lending event id overflow")?;
            }
            operation.credit_event_cursor = Some(cursor);
            if events.is_empty() {
                break;
            }
        }
        Ok(false)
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
