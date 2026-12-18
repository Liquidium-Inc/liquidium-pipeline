//! Proves which pool credits funded a sweep into one destination.
use super::*;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{AccountEntry, OtherMovement};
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

struct Input {
    amount: Nat,
    outflow: Option<(LedgerTransfer, Option<Nat>)>,
}

/// Removes prior debits and leaves any partially spent input unattributed.
fn consume(pending: &mut VecDeque<Input>, mut amount: Nat) -> Option<()> {
    while amount != 0u8 {
        let input = pending.front_mut()?;
        if input.amount > amount {
            input.amount -= amount;
            input.outflow = None;
            break;
        }
        amount -= pending.pop_front()?.amount;
    }
    Some(())
}

/// Replays account history from zero and consumes only the prefix present at each sweep snapshot.
pub(crate) fn prove(
    pool: Principal,
    destination: Principal,
    payout: &LedgerTransfer,
    entries: &[AccountEntry],
) -> Option<Vec<Contribution>> {
    let account = source(pool, destination);
    let mut pending = VecDeque::new();
    let mut last = None;
    for entry in entries.iter().rev() {
        if last.is_some_and(|index| index >= entry.index) {
            return None;
        }
        last = Some(entry.index);
        let Some((transfer, fee)) = entry.transfer.clone() else {
            match entry.other.clone()? {
                OtherMovement::Credit(to, amount) if is_ledger_account(&to, account) && amount != 0u8 => {
                    pending.push_back(Input { amount, outflow: None });
                }
                OtherMovement::Debit(from, amount) if is_ledger_account(&from, account) => consume(&mut pending, amount?)?,
                _ => {}
            }
            continue;
        };
        if transfer.index != entry.index {
            return None;
        }
        let incoming = is_ledger_account(&transfer.to, account);
        if !is_ledger_account(&transfer.from, account) {
            if incoming && transfer.amount != 0u8 {
                pending.push_back(Input {
                    amount: transfer.amount.clone(),
                    outflow: is_default_account(&transfer.from, pool).then_some((transfer, fee)),
                });
            }
            continue;
        }
        let fee = fee?;
        let gross = transfer.amount.clone() + fee.clone();
        if transfer.index != payout.index {
            consume(&mut pending, if incoming { fee } else { gross })?;
            continue;
        }
        if &transfer != payout || !is_default_account(&transfer.to, destination) || transfer.amount == 0u8 {
            return None;
        }
        let mut sum = Nat::from(0u8);
        let mut inputs = Vec::new();
        while sum < gross {
            let input = pending.pop_front()?;
            sum += input.amount.clone();
            inputs.push(input);
        }
        if sum != gross {
            return None;
        }
        return allocate(inputs, fee, gross);
    }
    None
}

/// Distributes indivisible fee units by largest remainder and then by earliest input.
fn allocate(inputs: Vec<Input>, fee: Nat, gross: Nat) -> Option<Vec<Contribution>> {
    let mut remainder = fee.clone();
    let mut order = Vec::new();
    let mut costs = Vec::new();
    for (index, input) in inputs.iter().enumerate() {
        let weighted = fee.clone() * input.amount.clone();
        let cost = weighted.clone() / gross.clone();
        remainder -= cost.clone();
        order.push((std::cmp::Reverse(weighted % gross.clone()), index));
        costs.push(cost);
    }
    order.sort_unstable();
    for (_, index) in order.into_iter().take(usize::try_from(&remainder.0).ok()?) {
        costs[index] += 1u8;
    }
    let mut parts = Vec::new();
    for (credit, cost) in inputs.into_iter().zip(costs) {
        if let Some((input, fee)) = credit.outflow {
            parts.push(Contribution {
                net: credit.amount - cost,
                input,
                fee: fee?,
            });
        }
    }
    parts.iter().any(|part| part.net != 0u8).then_some(parts)
}
