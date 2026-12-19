//! Writes the state of a held row: release to the swap, wait, save, and park for an operator.
use super::*;

impl<D: WalStore> ShareWithdrawWatcher<D> {
    /// Hands the row to the finalizer with the amount that arrived as its collateral.
    pub(super) async fn release(&self, entry: &mut HeldRow) -> Result<(), String> {
        if entry.holding.arrived == 0u8 {
            let rest = entry.holding.remaining();
            if entry.holding.open.is_some() || rest > Self::min_withdraw(entry) {
                return self.park(entry, "withdraw", "no confirmed payout".into()).await;
            }
            let note = format!(
                "retained {} as supplied capital, no tokens to swap",
                Self::shown(entry, &rest)
            );
            entry.holding.written_off += rest;
            entry.holding.last_note = Some(note);
            entry.holding.released_at = Some(now_ts());
            let status = if entry.holding.unresolved_payouts.is_empty() {
                ResultStatus::Succeeded
            } else {
                ResultStatus::FailedPermanent
            };
            return self.persist_holding(entry, status, None, None).await;
        }
        let now = now_ts();
        entry.holding.released_at = Some(now);
        entry.holding.open = None;
        let token = entry.wrapper.receipt.request.collateral_asset.clone();
        if let Some(liquidation) = entry.wrapper.receipt.liquidation_result.as_mut() {
            // The swap spends the amount that arrived, not the seized amount.
            liquidation.amounts.collateral_received = entry.holding.arrived.clone();
        }
        self.persist_holding(entry, ResultStatus::Enqueued, None, None).await?;
        info!(
            event = "share_holding_released",
            liq_id = %entry.row.id,
            seized = %ChainTokenAmount::from_raw(token.clone(), entry.holding.seized.clone()).formatted(),
            arrived = %ChainTokenAmount::from_raw(token.clone(), entry.holding.arrived.clone()).formatted(),
            interest = %ChainTokenAmount::from_raw(token, entry.holding.interest()).formatted(),
            held_secs = entry.holding.held_secs(now),
            "[shares] ✅ tokens withdrawn; row enqueued for finalization"
        );
        Ok(())
    }

    /// Saves the reason and the time of the next try.
    pub(super) async fn wait(&self, entry: &mut HeldRow, note: &str, secs: i64) -> Result<(), String> {
        entry.holding.next_try_at = now_ts() + secs;
        entry.holding.last_note = Some(note.to_string());
        self.save(entry).await
    }

    pub(super) async fn save(&self, entry: &mut HeldRow) -> Result<(), String> {
        self.persist_holding(entry, ResultStatus::HeldAsShares, None, None)
            .await
    }

    pub(super) async fn persist_holding(
        &self,
        entry: &mut HeldRow,
        status: ResultStatus,
        error: Option<String>,
        attempt: Option<crate::persistance::HoldingAttempt>,
    ) -> Result<(), String> {
        entry.wrapper.share_holding = Some(entry.holding.clone());
        let mut next = entry.row.clone();
        next.status = status;
        next.last_error = error;
        next.updated_at = now_ts();
        encode_meta(&mut next, &entry.wrapper)?;
        self.wal
            .save_holding(&entry.row, &next, attempt)
            .await
            .map_err(|error| error.to_string())?;
        entry.row = next;
        Ok(())
    }

    /// Stops automatic work on the row and tells an operator why.
    pub(super) async fn park(&self, entry: &mut HeldRow, step: &str, note: String) -> Result<(), String> {
        entry.holding.last_note = Some(note.clone());
        self.persist_holding(entry, ResultStatus::OperatorRequired, Some(note.clone()), None)
            .await?;
        warn!(liq_id = %entry.row.id, "[shares] 🛑 operator required: {note}");
        self.watchdog
            .notify(WatchdogEvent::OperatorRequired {
                execution_id: entry.row.id.clone(),
                venue: "lending shares".to_string(),
                pending_step: step.to_string(),
                owner: entry.holding.profile.to_string(),
                details: note,
            })
            .await;
        Ok(())
    }

    pub(super) async fn park_unreadable(&self, row_id: &str, reason: &str) {
        let note = format!("held row cannot be read: {reason}");
        if let Err(error) = self
            .wal
            .update_failure(row_id, ResultStatus::OperatorRequired, note, false)
            .await
        {
            warn!(liq_id = %row_id, "[shares] failed to park an unreadable row: {error}");
        }
    }
}
