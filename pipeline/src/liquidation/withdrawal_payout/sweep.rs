//! Proves which pool credits funded a sweep into one destination.
use super::*;
use liquidium_pipeline_connectors::backend::ledger_history_backend::AccountEntry;
use std::collections::VecDeque;

#[derive(Debug)]
pub(crate) struct Contribution {
    pub input: LedgerTransfer,
    pub fee: Nat,
    pub net: Nat,
}

/// Derives the pool's native outflow account for this principal.
pub(crate) fn source(pool: Principal, destination: Principal) -> Account {
    let mut bytes = [0; 32];
    bytes[0] = 5;
    let principal = destination.as_slice();
    bytes[2] = principal.len() as u8;
    bytes[3..3 + principal.len()].copy_from_slice(principal);
    Account {
        owner: pool,
        subaccount: Some(bytes),
    }
}

/// Replays account history from zero and consumes only the prefix present at each sweep snapshot.
pub(crate) fn prove(
    pool: Principal,
    destination: Principal,
    payout: &LedgerTransfer,
    entries: Vec<AccountEntry>,
) -> Option<Vec<Contribution>> {
    let account = source(pool, destination);
    let mut pending = VecDeque::new();
    let mut last = None;
    for entry in entries.into_iter().rev() {
        if last.is_some_and(|index| index >= entry.index) {
            return None;
        }
        last = Some(entry.index);
        let (transfer, fee) = entry.transfer?;
        if transfer.index != entry.index || transfer.amount == 0u8 {
            return None;
        }
        if is_ledger_account(&transfer.to, account) && is_default_account(&transfer.from, pool) {
            pending.push_back((transfer, fee));
            continue;
        }
        if !is_ledger_account(&transfer.from, account) || !is_default_account(&transfer.to, destination) {
            return None;
        }
        let fee = fee?;
        let gross = transfer.amount.clone() + fee.clone();
        let mut sum = Nat::from(0u8);
        let mut inputs = Vec::new();
        while sum < gross {
            let input = pending.pop_front()?;
            sum += input.0.amount.clone();
            inputs.push(input);
        }
        if sum != gross {
            return None;
        }
        if transfer.index == payout.index {
            if &transfer != payout {
                return None;
            }
            return allocate(inputs, fee, gross);
        }
    }
    None
}

/// Distributes indivisible fee units by largest remainder and then by earliest input.
fn allocate(inputs: Vec<(LedgerTransfer, Option<Nat>)>, fee: Nat, gross: Nat) -> Option<Vec<Contribution>> {
    let mut remainder = fee.clone();
    let mut order = Vec::new();
    let mut parts = Vec::new();
    for (index, (input, first_fee)) in inputs.into_iter().enumerate() {
        let weighted = fee.clone() * input.amount.clone();
        let cost = weighted.clone() / gross.clone();
        remainder -= cost.clone();
        order.push((std::cmp::Reverse(weighted % gross.clone()), index));
        parts.push(Contribution {
            net: input.amount.clone() - cost,
            input,
            fee: first_fee?,
        });
    }
    order.sort_unstable();
    for (_, index) in order.into_iter().take(usize::try_from(&remainder.0).ok()?) {
        parts[index].net -= 1u8;
    }
    parts.iter().all(|part| part.net != 0u8).then_some(parts)
}
