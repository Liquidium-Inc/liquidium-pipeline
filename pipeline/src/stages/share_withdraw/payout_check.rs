//! Checks accepted withdrawal payouts and parks withdrawals whose acceptance is unknown.
use super::*;

impl<D: WalStore> ShareWithdrawWatcher<D> {
    pub(super) async fn check_payout(
        &self,
        entry: &mut HeldRow,
        outflow_id: String,
        amount: Nat,
        after_index: u64,
        at: i64,
    ) -> Result<(), String> {
        let token = entry.wrapper.receipt.request.collateral_asset.clone();
        let overdue = now_ts() - at > PAYOUT_PARK_SECS;
        let query = PayoutQuery::for_withdrawal(
            token,
            entry.holding.pool,
            self.destination(entry),
            outflow_id.clone(),
            after_index,
            &amount,
        );
        let lookup = match &self.payouts {
            Some(service) => match service.settle_withdrawal(&query, None).await {
                Ok(true) => return Ok(()),
                Ok(false) => Ok(None),
                Err(error) => Err(error),
            },
            None => self.positions.arrived(query).await,
        };
        let found = match lookup {
            Ok(found) => found,
            // A lookup that keeps failing goes to an operator at the same time as a payout that does not show.
            // The withdraw stays open.
            Err(error) if overdue => {
                let note = format!(
                    "the ledger lookup for the payout of withdraw {outflow_id} of {} still fails \
                     after {} minutes: {error}; \
                     the withdraw stays open; release the row to look again",
                    Self::shown(entry, &amount),
                    PAYOUT_PARK_SECS / 60
                );
                return self.park(entry, "payout", note).await;
            }
            Err(error) => return Err(error),
        };
        let Some(arrived) = found else {
            if overdue {
                let note = format!(
                    "withdraw {outflow_id} of {} left the position, but its payout is not on the ledger after {} minutes; \
                     release the row to wait again",
                    Self::shown(entry, &amount),
                    PAYOUT_PARK_SECS / 60
                );
                return self.park(entry, "payout", note).await;
            }
            return Ok(());
        };
        entry.holding.arrived += arrived.clone();
        entry.holding.open = None;
        entry.holding.last_note = None;
        info!(
            event = "share_withdraw_arrived",
            liq_id = %entry.row.id,
            outflow_id = %outflow_id,
            arrived = %Self::shown(entry, &arrived),
            remaining = %Self::shown(entry, &entry.holding.remaining()),
            "[shares] 📥 payout arrived"
        );
        if entry.holding.remaining() <= Self::min_withdraw(entry) {
            return self.release(entry).await;
        }
        self.save(entry).await
    }

    /// Parks an unknown withdrawal after its signed expiry and clock margin.
    pub(super) async fn review_unknown_withdraw(
        &self,
        entry: &mut HeldRow,
        amount: Nat,
        expiry_timestamp: Option<u64>,
    ) -> Result<(), String> {
        if self.recover_withdrawal(entry).await? {
            return Ok(());
        }
        let Some(expiry_timestamp) = expiry_timestamp else {
            return self
                .park(
                    entry,
                    "withdraw",
                    "the unknown withdraw has no saved signed expiry; its outcome needs operator reconciliation"
                        .to_string(),
                )
                .await;
        };
        if now_ts().max(0) as u64 <= expiry_timestamp.saturating_add(CLOCK_MARGIN_SECS as u64) {
            return Ok(());
        }
        let note = format!(
            "the outcome of the expired withdrawal of {} is unknown. Check Lending for its outflow before answering `landed <withdraw id>` or `absent`",
            Self::shown(entry, &amount)
        );
        self.park(entry, "withdraw", note).await
    }
}
