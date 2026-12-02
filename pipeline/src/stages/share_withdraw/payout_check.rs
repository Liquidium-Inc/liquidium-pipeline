//! Looks for the payout of an accepted withdraw, and clears a withdraw with an unknown outcome.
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

    /// Parks a withdraw with an unknown outcome when the share count changed, and clears it when the count is the same
    /// after the request expired. Interest does not change the count, and the canister refuses an expired request.
    pub(super) async fn resolve_unknown_withdraw(
        &self,
        entry: &mut HeldRow,
        amount: Nat,
        shares_before: Nat,
        at: i64,
    ) -> Result<(), String> {
        let position = self
            .positions
            .position(entry.holding.profile, entry.holding.pool)
            .await?;
        if position.shares != shares_before {
            let note = format!(
                "the outcome of a withdraw of {} is not known, and the position changed; \
                 answer `landed <withdraw id>` if it ran, or `absent` if it did not",
                Self::shown(entry, &amount)
            );
            return self.park(entry, "withdraw", note).await;
        }
        // Before its expiry, the request can still run, so an equal count proves nothing yet.
        if now_ts() - at <= WITHDRAW_EXPIRY_SECS + CLOCK_MARGIN_SECS {
            return Ok(());
        }
        entry.holding.open = None;
        entry.holding.last_note = Some("a withdraw call did not run; it is tried again".to_string());
        entry.holding.next_try_at = now_ts() + RETRY_SECS;
        info!(liq_id = %entry.row.id, "[shares] withdraw call did not run; the position is unchanged");
        self.save(entry).await
    }
}
