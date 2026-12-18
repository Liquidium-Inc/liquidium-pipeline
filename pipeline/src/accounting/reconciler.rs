//! Protects only balance increases that could be proceeds of unsettled swaps.
use candid::{Nat, Principal};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use serde::{Deserialize, Serialize};

use super::wallet::{DebitId, Obligations};
use crate::{
    liquidation::{
        funding_policy::SelectedFunding, liquidation_math::oracle_implied_output, share_position_adapter::ledger_of,
    },
    persistance::WalStore,
    stages::executor::ExecutionReceipt,
    utils::{nat_saturating_sub, now_ts},
};

/// Records the free balance before the first venue call, adjusted for subsequent journaled spending.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Provisional {
    pub opening: Nat,
    pub expected: Option<Nat>,
    pub started: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reflected: Vec<DebitId>,
}

impl Provisional {
    /// Adjusts a swap once the journal confirms a debit, leaving earlier observed drops intact.
    pub(crate) fn spent(&mut self, id: &DebitId, amount: &Nat) {
        if let Some(index) = self.reflected.iter().position(|saved| saved == id) {
            self.reflected.swap_remove(index);
        } else {
            self.opening = nat_saturating_sub(&self.opening, amount);
        }
    }

    pub(crate) fn top_up(&mut self, at: i64, amount: &Nat) {
        if at > self.started {
            self.opening += amount.clone();
        }
    }
}

/// Combines overlapping returns on the same ledger without assigning individual transfer blocks.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Incoming {
    pub collateral: Nat,
    pub swaps: Vec<(String, Provisional)>,
}

impl Incoming {
    pub fn pending(&self) -> bool {
        self.collateral != 0u8 || !self.swaps.is_empty()
    }

    /// Excludes confirmed refills before measuring the increase across all open swaps.
    pub fn before_debits(&self, observed: &Nat, reserved: &Nat) -> Nat {
        let free = nat_saturating_sub(observed, &(reserved.clone() + self.collateral.clone()));
        let Some(opening) = self.swaps.iter().map(|(_, claim)| &claim.opening).min() else {
            return free;
        };
        let increase = nat_saturating_sub(&free, opening);
        let expected = self
            .swaps
            .iter()
            .try_fold(Nat::default(), |sum, (_, claim)| Some(sum + claim.expected.clone()?));
        let protected = match expected {
            Some(amount) => amount.min(increase),
            None => increase,
        };
        free - protected
    }
}

/// Uses the larger reported amount when collateral is paid as shares.
pub(crate) fn confirmed_return(amounts: liquidium_pipeline_core::types::protocol_types::LiquidationAmounts) -> Nat {
    amounts
        .collateral_received_as_shares_native
        .unwrap_or_default()
        .max(amounts.collateral_received)
}

/// Estimates a same-token return until Lending provides the actual collateral amount.
pub(crate) fn direct_return(request: &crate::executors::executor::ExecutorRequest) -> Nat {
    let profit = Nat::from(request.expected_profit.max(0) as u128);
    let proceeds = request.liquidation.debt_amount.clone() + profit;
    proceeds.max(request.min_collateral_amount.clone())
}

/// Saves one opening observation before the swap can move funds, including across retries.
pub(crate) async fn protect_swap<A: PipelineAgent, D: WalStore>(
    db: &D,
    agent: &A,
    id: &str,
    receipt: &ExecutionReceipt,
) -> Result<(), String> {
    let req = &receipt.request;
    let Some(swap) = req.swap_args.as_ref() else {
        return Ok(());
    };
    if !matches!(req.funding, SelectedFunding::Supply { .. }) || swap.receive_asset != req.debt_asset.asset_id() {
        return Ok(());
    }
    let Some(address) = swap.receive_address.as_deref() else {
        return Ok(());
    };
    let owner = Principal::from_text(address).map_err(|e| e.to_string())?;
    let ledger = ledger_of(&req.debt_asset)?;
    let Some(checkpoint) = db.swap_checkpoint(id, owner, ledger).await.map_err(|e| e.to_string())? else {
        return Ok(());
    };
    let expected = receipt.liquidation_result.as_ref().and_then(|result| {
        oracle_implied_output(
            &result.amounts.collateral_received,
            &req.ref_price,
            &req.debt_ref_price,
            req.collateral_asset.decimals().into(),
            req.debt_asset.decimals().into(),
        )
        .ok()
        .filter(|n| *n != 0u8)
    });
    let observed = super::wallet::balance(agent, owner, ledger)
        .await
        .map_err(|e| e.to_string())?;
    db.save_swap_opening(id, checkpoint, observed, expected)
        .await
        .map_err(|e| e.to_string())
}

/// Identifies the wallet and journal state that preceded the live balance read.
pub struct SwapCheckpoint {
    pub(crate) owner: Principal,
    pub(crate) ledger: Principal,
    pub(crate) journal: Obligations,
}

impl SwapCheckpoint {
    /// Recognizes an exact drop across outstanding debits with no intervening journal settlement.
    /// Keeps the claims themselves until their individual outcomes are confirmed.
    fn reflected_debits(&self, observed: &Nat) -> Vec<DebitId> {
        let journal = &self.journal;
        let mut high = observed;
        for debit in &journal.debits {
            let Some(before) = &debit.before else { return Vec::new() };
            if before.settled != journal.settled {
                return Vec::new();
            }
            high = high.max(&before.balance);
        }
        if *high != observed.clone() + journal.claimed() {
            return Vec::new();
        }
        journal.debits.iter().map(|debit| debit.id.clone()).collect()
    }

    pub(crate) fn opening(&self, observed: &Nat, expected: Option<Nat>) -> Provisional {
        Provisional {
            opening: self.journal.incoming.before_debits(observed, &self.journal.reserved),
            expected,
            started: now_ts(),
            reflected: self.reflected_debits(observed),
        }
    }
}
