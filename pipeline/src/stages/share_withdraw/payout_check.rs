//! Looks for the payout of an accepted withdraw, and clears a withdraw with an unknown outcome.
use super::*;
use crate::liquidation::share_position_adapter::ledger_of;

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
        let fees = token.fee() * Nat::from(MAX_PAYOUT_FEES);
        let min_amount = if amount > fees {
            amount.clone() - fees
        } else {
            Nat::from(1u8)
        };
        let overdue = now_ts() - at > PAYOUT_PARK_SECS;
        let lookup = self
            .positions
            .arrived(PayoutQuery {
                token,
                pool: entry.holding.pool,
                destination: self.destination(entry),
                outflow_id: outflow_id.clone(),
                after_index,
                min_amount,
                max_amount: amount.clone(),
            })
            .await;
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

    /// Clears an unknown withdraw when a read that started after its expiry finds the same share count.
    /// Parks the row when the count changed, or when the intent has no expiry.
    pub(super) async fn resolve_unknown_withdraw(
        &self,
        entry: &mut HeldRow,
        amount: Nat,
        shares_before: Nat,
        expiry_timestamp: Option<u64>,
    ) -> Result<(), String> {
        let read_started_at = now_ts().max(0) as u64;
        let ledger = ledger_of(&entry.wrapper.receipt.request.collateral_asset)?;
        let position = self
            .positions
            .confirmed_position(entry.holding.profile, entry.holding.pool, ledger)
            .await?;
        if position.shares != shares_before {
            let note = format!(
                "the outcome of a withdraw of {} is not known, and the position changed; \
                 answer `landed <withdraw id>` if it ran, or `absent` if it did not",
                Self::shown(entry, &amount)
            );
            return self.park(entry, "withdraw", note).await;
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
        // Keeps an unchanged read that began too early, even when its reply arrived after the deadline.
        if read_started_at <= expiry_timestamp.saturating_add(CLOCK_MARGIN_SECS as u64) {
            return Ok(());
        }
        entry.holding.open = None;
        entry.holding.last_note = Some("a withdraw call did not run; it is tried again".to_string());
        entry.holding.next_try_at = now_ts() + RETRY_SECS;
        info!(liq_id = %entry.row.id, "[shares] withdraw call did not run; the position is unchanged");
        self.save(entry).await
    }
}
