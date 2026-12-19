//! The state of collateral that a liquidation paid as supply shares, until the bot withdraws the tokens.
use candid::{Nat, Principal};
use serde::{Deserialize, Serialize};

use crate::utils::nat_saturating_sub;

/// A withdraw that is not finished.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum OpenWithdraw {
    /// The bot saves this before the call. If it stays after the call, the bot does not know the outcome.
    Submitting {
        /// The amount that the call asks for.
        amount: Nat,
        /// Records the position's share count before the call for review.
        shares_before: Nat,
        /// The expiry of the signed request, in Unix seconds. None for an intent saved before this field.
        #[serde(default)]
        expiry_timestamp: Option<u64>,
        after_index: u64,
        at: i64,
    },
    /// The canister accepted the withdraw. The payout comes later.
    Accepted {
        outflow_id: String,
        amount: Nat,
        /// The newest ledger transaction of the destination before the call.
        after_index: u64,
        at: i64,
    },
}

/// Preserves attribution bounds for a closed outflow without reopening the holding.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClosedPayout {
    pub outflow_id: String,
    pub amount: Nat,
    pub after_index: u64,
    pub reason: String,
}

/// Records a verified debit independently of when its tokens reach the destination.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AcceptedWithdrawal {
    pub outflow_id: String,
    pub pool: Principal,
    pub ledger: Principal,
    pub destination: Principal,
    pub amount: Nat,
    pub accepted_at: i64,
    pub budgeted_fees: Nat,
}

impl AcceptedWithdrawal {
    /// Records the confirmed outflow and budgets fees for its route.
    pub(crate) fn new(
        accepted: &crate::liquidation::share_position_adapter::WithdrawAccepted,
        token: &liquidium_pipeline_core::tokens::chain_token::ChainToken,
        pool: Principal,
        destination: Principal,
        now: i64,
    ) -> Result<Self, String> {
        let ledger = crate::liquidation::share_position_adapter::ledger_of(token)?;
        let fees = if AcceptedWithdrawal::uses_subaccount(ledger) {
            2u8
        } else {
            1u8
        };
        Ok(Self {
            outflow_id: accepted.outflow_id.clone(),
            pool,
            ledger,
            destination,
            amount: accepted.amount.clone(),
            // Uses observation time when the certified reply carries no event time.
            accepted_at: accepted.accepted_at.unwrap_or(now),
            budgeted_fees: token.fee() * fees,
        })
    }

    pub(crate) fn net(&self) -> Nat {
        nat_saturating_sub(&self.amount, &self.budgeted_fees)
    }

    pub(crate) fn uses_subaccount(ledger: Principal) -> bool {
        ledger.to_text() != crate::utils::ICP_LEDGER_PRINCIPAL
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ShareHolding {
    /// The lending profile that holds the shares.
    pub profile: Principal,
    pub pool: Principal,
    /// The value of the shares in native units when the liquidation paid them.
    pub seized: Nat,
    /// The amount that accepted withdraws took out of the position.
    pub withdrawn: Nat,
    /// Records the verified native value retained in the funding position.
    #[serde(default)]
    pub retained: Nat,
    /// The amount that arrived at the destination, after the ledger fees of the pool.
    pub arrived: Nat,
    #[serde(default)]
    pub open: Option<OpenWithdraw>,
    pub held_since: i64,
    #[serde(default)]
    pub released_at: Option<i64>,
    /// The bot tries no withdraw before this time.
    #[serde(default)]
    pub next_try_at: i64,
    #[serde(default)]
    pub last_note: Option<String>,
    /// The amount that an operator declared absent from the position. The row does not wait for it.
    #[serde(default)]
    pub written_off: Nat,
    #[serde(default)]
    pub earmarked_shares: Option<Nat>,
    #[serde(default)]
    pub(crate) withdrawal_ingress: Option<ic_agent::RequestId>,
    /// Saves the pre-signing index to bound the shares burned by the accepted amount.
    #[serde(default)]
    pub(crate) withdrawal_index: Option<Nat>,
    #[serde(default)]
    pub share_event_cursor: Option<u128>,
    #[serde(default)]
    pub unresolved_payouts: Vec<ClosedPayout>,
    #[serde(default)]
    pub withdrawals: Vec<AcceptedWithdrawal>,
}

impl ShareHolding {
    /// Records one slice against the saved request before any payout or swap work.
    pub(crate) fn record_withdrawal(
        &mut self,
        accepted: &crate::liquidation::share_position_adapter::WithdrawAccepted,
        token: &liquidium_pipeline_core::tokens::chain_token::ChainToken,
        destination: Principal,
        now: i64,
    ) -> Result<(), String> {
        let Some(OpenWithdraw::Submitting { amount, .. }) = &self.open else {
            return Err("missing submitted withdrawal".into());
        };
        if accepted.amount == 0u8
            || accepted.amount > *amount
            || accepted.outflow_id.is_empty()
            || self
                .withdrawals
                .iter()
                .any(|slice| slice.outflow_id == accepted.outflow_id)
        {
            return Err("withdrawal conflicts with the saved holding".into());
        }
        self.withdrawals
            .push(AcceptedWithdrawal::new(accepted, token, self.pool, destination, now)?);
        self.accept_debit(&accepted.amount);
        Ok(())
    }

    /// Retires only the accepted slice of this holding.
    pub(crate) fn accept_debit(&mut self, amount: &Nat) {
        self.withdrawn += amount.clone();
        if let Some(index) = self.withdrawal_index.take().filter(|index| *index != 0u8)
            && let Some(held) = &mut self.earmarked_shares
        {
            let burned = crate::liquidation::supply_reservations::native_to_shares_ceil(amount, &index);
            *held = nat_saturating_sub(held, &burned);
        }
    }

    /// Protects legacy withdrawals that could still consume shares outside an earmark.
    pub(crate) fn needs_pool_guard(&self) -> bool {
        self.debit_pending() && (self.earmarked_shares.is_none() || self.withdrawal_index.is_none())
    }

    /// Returns true while a withdrawal could still debit the position.
    pub(crate) fn debit_pending(&self) -> bool {
        matches!(self.open, Some(OpenWithdraw::Submitting { .. }))
    }

    pub fn new(profile: Principal, pool: Principal, seized: Nat, now: i64) -> Self {
        Self {
            profile,
            pool,
            seized,
            withdrawn: Nat::from(0u8),
            retained: Nat::default(),
            arrived: Nat::from(0u8),
            open: None,
            held_since: now,
            released_at: None,
            next_try_at: 0,
            last_note: None,
            written_off: Nat::from(0u8),
            earmarked_shares: None,
            withdrawal_ingress: None,
            withdrawal_index: None,
            share_event_cursor: None,
            unresolved_payouts: Vec::new(),
            withdrawals: Vec::new(),
        }
    }

    /// Returns the amount that the row still has in the position.
    pub fn remaining(&self) -> Nat {
        let gone = self.withdrawn.clone() + self.written_off.clone() + self.retained.clone();
        nat_saturating_sub(&self.seized, &gone)
    }

    /// Budgets the net accepted slices before any confirmation of delivery.
    pub(crate) fn net_withdrawals(&self) -> Nat {
        self.withdrawals
            .iter()
            .filter(|slice| {
                !self
                    .unresolved_payouts
                    .iter()
                    .any(|closed| closed.outflow_id == slice.outflow_id)
            })
            .fold(Nat::default(), |sum, slice| sum + slice.net())
    }

    /// Returns the supply interest: the amount that the withdraws took above the seized amount.
    pub fn interest(&self) -> Nat {
        nat_saturating_sub(&self.withdrawn, &self.seized)
    }

    /// Returns the seconds between the liquidation and the release to the swap, or until `now` while it is held.
    pub fn held_secs(&self, now: i64) -> i64 {
        (self.released_at.unwrap_or(now) - self.held_since).max(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remaining_and_interest_follow_the_withdrawn_amount() {
        let mut holding = ShareHolding::new(Principal::anonymous(), Principal::anonymous(), Nat::from(1_000u64), 10);
        assert_eq!(holding.remaining(), Nat::from(1_000u64));
        holding.withdrawn = Nat::from(400u64);
        assert_eq!(holding.remaining(), Nat::from(600u64));
        assert_eq!(holding.interest(), Nat::from(0u8));
        // The last withdraw takes the whole position, which includes the interest.
        holding.withdrawn = Nat::from(1_007u64);
        assert_eq!(holding.remaining(), Nat::from(0u8));
        assert_eq!(holding.interest(), Nat::from(7u64));
    }

    #[test]
    fn a_written_off_amount_is_not_remaining() {
        let mut holding = ShareHolding::new(Principal::anonymous(), Principal::anonymous(), Nat::from(1_000u64), 10);
        holding.withdrawn = Nat::from(400u64);
        holding.written_off = Nat::from(600u64);
        assert_eq!(holding.remaining(), Nat::from(0u8));
        assert_eq!(holding.interest(), Nat::from(0u8));
    }

    #[test]
    fn a_holding_saved_without_the_later_fields_still_reads() {
        let holding = ShareHolding::new(Principal::anonymous(), Principal::anonymous(), Nat::from(5u8), 3);
        let mut json = serde_json::to_value(&holding).unwrap();
        for field in ["open", "released_at", "next_try_at", "last_note", "written_off"] {
            json.as_object_mut().unwrap().remove(field);
        }
        assert_eq!(serde_json::from_value::<ShareHolding>(json).unwrap(), holding);
    }

    /// Reads an older pending withdraw without inventing a signed expiry.
    #[test]
    fn a_submitting_withdraw_saved_without_its_expiry_still_reads() {
        let pending = OpenWithdraw::Submitting {
            amount: Nat::from(5u8),
            shares_before: Nat::from(7u8),
            expiry_timestamp: Some(60),
            after_index: 3,
            at: 0,
        };
        let mut json = serde_json::to_value(pending).unwrap();
        json["Submitting"].as_object_mut().unwrap().remove("expiry_timestamp");
        let pending: OpenWithdraw = serde_json::from_value(json).unwrap();
        assert!(matches!(
            pending,
            OpenWithdraw::Submitting {
                expiry_timestamp: None,
                ..
            }
        ));
    }

    /// A row from before the share payout has no request flag and no result field.
    #[test]
    fn a_request_and_a_result_saved_before_the_share_payout_still_read() {
        use liquidium_pipeline_core::types::protocol_types::{
            AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus, TransferStatus,
            TxStatus,
        };
        let request = LiquidationRequest {
            borrower: Principal::anonymous(),
            debt_pool_id: Principal::anonymous(),
            collateral_pool_id: Principal::anonymous(),
            debt_amount: Nat::from(7u8),
            receiver_address: Principal::anonymous(),
            buy_bad_debt: false,
            collateral_share_receiver: Some(Principal::anonymous()),
        };
        let mut json = serde_json::to_value(&request).unwrap();
        json.as_object_mut().unwrap().remove("collateral_share_receiver");
        let read: LiquidationRequest = serde_json::from_value(json).unwrap();
        assert_eq!(read.collateral_share_receiver, None);

        let tx = || TxStatus {
            tx_id: None,
            status: TransferStatus::Success,
        };
        let result = LiquidationResult {
            supply_funding: None,
            amounts: LiquidationAmounts {
                collateral_received: Nat::from(5u8),
                debt_repaid: Nat::from(4u8),
                collateral_received_as_shares_native: None,
            },
            collateral_asset: AssetType::Unknown,
            debt_asset: AssetType::Unknown,
            status: LiquidationStatus::Success,
            timestamp: 1,
            change_tx: tx(),
            collateral_tx: tx(),
            id: 9,
            collateral_share_receiver: Some(Principal::anonymous()),
        };
        let mut json = serde_json::to_value(&result).unwrap();
        json.as_object_mut().unwrap().remove("collateral_share_receiver");
        json.as_object_mut().unwrap().remove("supply_funding");
        let read: LiquidationResult = serde_json::from_value(json).unwrap();
        assert_eq!(read.collateral_share_receiver, None);
        assert_eq!(read.supply_funding, None);
    }
}
