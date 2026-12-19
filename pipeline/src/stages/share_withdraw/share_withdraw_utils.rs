//! Small helpers that every part of the withdraw step uses.
use super::*;

impl<D: WalStore> ShareWithdrawWatcher<D> {
    pub(super) fn destination(&self, entry: &HeldRow) -> Principal {
        entry
            .wrapper
            .receipt
            .request
            .share_withdrawal_destination(self.liquidator, self.trader)
    }

    /// Returns the least withdraw that the bot sends for the row's collateral.
    pub(super) fn min_withdraw(entry: &HeldRow) -> Nat {
        withdrawal_threshold(entry.wrapper.receipt.request.collateral_asset.fee())
    }

    /// Returns an amount of the row's collateral as text with its symbol.
    pub(super) fn shown(entry: &HeldRow, amount: &Nat) -> String {
        ChainTokenAmount::from_raw(entry.wrapper.receipt.request.collateral_asset.clone(), amount.clone()).formatted()
    }
}
