//! Writes the state of a held row: release to the swap, wait, save, and park for an operator.
use super::*;

impl<D: WalStore> ShareWithdrawWatcher<D> {
    /// Releases verified same-asset collateral or unswappable dust in the funding profile.
    pub(super) async fn retain_supply(&self, entry: &mut HeldRow) -> Result<bool, String> {
        use crate::liquidation::funding_policy::SelectedFunding;
        let request = &entry.wrapper.receipt.request;
        let SelectedFunding::Supply { profile } = request.funding else {
            return Ok(false);
        };
        if request.swap_args.is_some() || entry.holding.withdrawn != 0u8 {
            return Ok(false);
        }
        let holding = &entry.holding;
        let same_asset = request.collateral_asset.asset_id() == request.debt_asset.asset_id();
        if profile != holding.profile
            || request.liquidation.collateral_share_receiver != Some(profile)
            || request.liquidation.collateral_pool_id != holding.pool
            || (!same_asset && holding.remaining() > Self::min_withdraw(entry))
        {
            self.park(
                entry,
                "share credit",
                "retained shares do not match the funding profile or asset".into(),
            )
            .await?;
            return Ok(true);
        }
        if !holding.earmarked_shares.as_ref().is_some_and(|shares| *shares != 0u8) {
            return Ok(true);
        }
        self.release_no_swap(entry).await?;
        Ok(true)
    }

    /// Includes verified shares left below the withdrawal threshold in the provisional outcome.
    async fn release_no_swap(&self, entry: &mut HeldRow) -> Result<(), String> {
        let holding = &mut entry.holding;
        let rest = holding.remaining();
        if rest != 0u8 && holding.earmarked_shares.as_ref().is_some_and(|shares| *shares != 0u8) {
            holding.retained += rest;
            holding.last_note = Some("retained as supplied capital".into());
        } else {
            holding.written_off += rest;
        }
        holding.released_at = Some(now_ts());
        self.persist_holding(entry, ResultStatus::Enqueued, None, None).await
    }

    /// Hands the finalizer a budget after all material slices have been debited.
    pub(super) async fn release(&self, entry: &mut HeldRow) -> Result<(), String> {
        let rest = entry.holding.remaining();
        if entry.holding.open.is_some() || rest > Self::min_withdraw(entry) {
            return self
                .park(
                    entry,
                    "withdraw",
                    "unresolved share debit or remaining collateral".into(),
                )
                .await;
        }
        if entry.wrapper.receipt.request.swap_args.is_none() {
            return self.release_no_swap(entry).await;
        }
        let budget = entry.holding.net_withdrawals();
        if budget == 0u8 {
            let note = format!(
                "retained {} as supplied capital, no tokens to swap",
                Self::shown(entry, &rest)
            );
            entry.holding.written_off += rest;
            entry.holding.last_note = Some(note);
            entry.holding.released_at = Some(now_ts());
            return self.persist_holding(entry, ResultStatus::Succeeded, None, None).await;
        }
        entry.holding.written_off += rest;
        let now = now_ts();
        entry.holding.released_at = Some(now);
        entry.holding.open = None;
        let token = entry.wrapper.receipt.request.collateral_asset.clone();
        if let Some(liquidation) = entry.wrapper.receipt.liquidation_result.as_mut()
        {
            liquidation.amounts.collateral_received = budget.clone();
        }
        self.persist_holding(entry, ResultStatus::Enqueued, None, None).await?;
        info!(
            event = "share_holding_released",
            liq_id = %entry.row.id,
            seized = %ChainTokenAmount::from_raw(token.clone(), entry.holding.seized.clone()).formatted(),
            budget = %ChainTokenAmount::from_raw(token.clone(), budget).formatted(),
            interest = %ChainTokenAmount::from_raw(token, entry.holding.interest()).formatted(),
            held_secs = entry.holding.held_secs(now),
            "[shares] withdrawal budget ready for finalization"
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
