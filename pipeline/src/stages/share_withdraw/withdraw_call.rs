//! Starts a withdraw: reads the pool and the position, decides the amount, and calls the canister.
use super::withdraw_rules::{AfterFailure, WithdrawInputs, WithdrawStep, after_failure, next_withdraw};
use super::*;
use crate::liquidation::share_position_adapter::{SharePosition, ledger_of};

/// A withdraw whose intent is saved, ready for the call.
struct SavedIntent {
    update: Option<ic_agent::agent::signed::SignedUpdate>,
    amount: Nat,
    destination: Principal,
    expiry_timestamp: u64,
}

impl<D: WalStore> ShareWithdrawWatcher<D> {
    /// Moves a due row by the withdraw rules: releases it, makes it wait, parks it, or withdraws.
    /// A withdraw saves its intent before the call, so the next tick can resolve a crash or a lost reply.
    pub(super) async fn start_withdraw(&self, entry: &mut HeldRow) -> Result<(), String> {
        let now = now_ts();
        // The step checks the wait before the reads. A waiting row then costs no canister call.
        if now < entry.holding.next_try_at {
            return Ok(());
        }
        if let Some(service) = &self.supply
            && entry.holding.earmarked_shares.is_none()
            && entry.holding.withdrawn == 0u8
            && let Some(result) = &entry.wrapper.receipt.liquidation_result
        {
            let previous = entry.holding.share_event_cursor;
            service
                .attribute_shares(result.id, result.timestamp, &mut entry.holding)
                .await?;
            if entry.holding.earmarked_shares.is_none() && entry.holding.share_event_cursor == previous {
                let reason = "no matching Lending share credit at the end of event history";
                if now.saturating_sub(entry.holding.held_since) >= SHARE_CREDIT_REVIEW_SECS {
                    return self.park(entry, "share credit", reason.into()).await;
                }
                return self.wait(entry, reason, RETRY_SECS).await;
            }
            self.save(entry).await?;
            if entry.holding.earmarked_shares.is_none() {
                return Ok(());
            }
        }
        if self.retain_supply(entry).await? {
            return Ok(());
        }
        let (step, position) = self.next_step(entry).await?;
        let amount = match step {
            WithdrawStep::Release => return self.release(entry).await,
            WithdrawStep::Wait(reason) => return self.wait(entry, reason, RETRY_SECS).await,
            WithdrawStep::ParkShortPosition => return self.park_short_position(entry, &position.native).await,
            WithdrawStep::Withdraw(amount) => amount,
        };
        let intent = self.save_intent(entry, amount, position.shares, now).await?;
        self.call_withdraw(entry, intent).await
    }

    /// Returns the next step of the row by the withdraw rules, and the position that the rules used.
    async fn next_step(&self, entry: &mut HeldRow) -> Result<(WithdrawStep, SharePosition), String> {
        let pool = entry.holding.pool;
        let ledger = ledger_of(&entry.wrapper.receipt.request.collateral_asset)?;
        let liquidity = self.positions.available_liquidity(pool).await?;
        let position = self
            .positions
            .confirmed_position(entry.holding.profile, pool, ledger)
            .await?;
        let min_withdraw = Self::min_withdraw(entry);
        let mut remaining = entry.holding.remaining();
        if remaining > min_withdraw
            && let Some(held) = &entry.holding.earmarked_shares
        {
            let available = if *held == 0u8 {
                Nat::from(0u8)
            } else if let Some(index) = position.normalized_lending_index() {
                let value = held.clone() * index.clone() / liquidium_pipeline_core::ray_math::RAY;
                entry.holding.withdrawal_index = Some(index);
                value
            } else if position.native <= min_withdraw {
                return Ok((WithdrawStep::ParkShortPosition, position));
            } else {
                return Err("missing lending index".into());
            };
            if available <= min_withdraw {
                // Drops only the rounding difference before reporting the remaining supplied dust.
                entry.holding.written_off += remaining.clone() - available.clone();
            }
            remaining = remaining.min(available);
        }
        let step = next_withdraw(&WithdrawInputs {
            remaining,
            min_withdraw,
            liquidity,
            position_value: position.native.clone(),
        });
        Ok((step, position))
    }

    /// Parks a row whose position holds no more than the least withdraw, while the row still expects more.
    async fn park_short_position(&self, entry: &mut HeldRow, position_value: &Nat) -> Result<(), String> {
        let note = format!(
            "the position holds {}, not more than the least withdraw, but the row still expects {}",
            Self::shown(entry, position_value),
            Self::shown(entry, &entry.holding.remaining())
        );
        self.park(entry, "withdraw", note).await
    }

    /// Saves the signed intent and position before submitting a withdrawal.
    /// The next tick then sees a crash or a lost reply.
    async fn save_intent(
        &self,
        entry: &mut HeldRow,
        amount: Nat,
        shares_before: Nat,
        at: i64,
    ) -> Result<SavedIntent, String> {
        let destination = self.destination(entry);
        let expiry_timestamp = (now_ts() + WITHDRAW_EXPIRY_SECS) as u64;
        let (update, attempt) = if let Some(service) = &self.supply {
            let signed = service.sign_withdrawal(
                entry.holding.profile,
                entry.holding.pool,
                amount.clone(),
                destination,
                expiry_timestamp,
            )?;
            let attempt = crate::persistance::HoldingAttempt::Signed {
                network: service.withdrawal_network(),
                id: signed.request_id,
                profile: entry.holding.profile,
                pool: entry.holding.pool,
                destination,
                expiry: expiry_timestamp,
            };
            (Some(signed), Some(attempt))
        } else {
            (None, None)
        };
        entry.holding.withdrawal_ingress = update.as_ref().map(|update| update.request_id);
        entry.holding.open = Some(OpenWithdraw::Submitting {
            amount: amount.clone(),
            shares_before,
            expiry_timestamp: Some(expiry_timestamp),
            at,
        });
        self.persist_holding(entry, ResultStatus::HeldAsShares, None, attempt)
            .await?;
        Ok(SavedIntent {
            update,
            amount,
            destination,
            expiry_timestamp,
        })
    }

    /// Calls the canister, and records the withdraw or its failure.
    async fn call_withdraw(&self, entry: &mut HeldRow, intent: SavedIntent) -> Result<(), String> {
        let call = if let (Some(service), Some(update)) = (&self.supply, &intent.update) {
            service.send_withdrawal(update).await
        } else {
            self.positions
                .withdraw(
                    entry.holding.profile,
                    entry.holding.pool,
                    intent.amount.clone(),
                    intent.destination,
                    intent.expiry_timestamp,
                )
                .await
        };
        match call {
            Ok(accepted) => self.record_accepted(entry, accepted, &intent).await,
            Err(failure) => self.record_failure(entry, failure).await,
        }
    }

    pub(super) async fn recover_withdrawal(&self, entry: &mut HeldRow) -> Result<bool, String> {
        let Some(OpenWithdraw::Submitting {
            amount,
            shares_before,
            expiry_timestamp,
            ..
        }) = entry.holding.open.clone()
        else {
            return Ok(false);
        };
        let Some(service) = &self.supply else { return Ok(false) };
        let Some(id) = &entry.holding.withdrawal_ingress else {
            return Ok(false);
        };
        let Some(result) = service
            .recover_withdrawal(crate::liquidation::supply_service::WithdrawalAttempt {
                id,
                key: crate::liquidation::supply_reservations::SupplyPositionKey {
                    profile: entry.holding.profile,
                    pool: entry.holding.pool,
                },
                destination: self.destination(entry),
                amount: &amount,
                shares_before: Some(&shares_before),
                token: Some(&entry.wrapper.receipt.request.collateral_asset),
                expiry: expiry_timestamp,
            })
            .await?
        else {
            return Ok(false);
        };
        let intent = SavedIntent {
            amount,
            destination: self.destination(entry),
            expiry_timestamp: expiry_timestamp.unwrap_or_default(),
            update: None,
        };
        match result {
            Ok(accepted) => self.record_accepted(entry, accepted, &intent).await?,
            Err(WithdrawFailure::Ambiguous(_)) => return Ok(false),
            Err(error) => self.record_failure(entry, error).await?,
        }
        Ok(true)
    }

    /// Imports a previous watcher's accepted outflow without debiting its shares again.
    pub(super) async fn resume_accepted(
        &self,
        entry: &mut HeldRow,
        outflow_id: String,
        amount: Nat,
        at: i64,
    ) -> Result<(), String> {
        if amount == 0u8
            || amount > entry.holding.withdrawn
            || outflow_id.trim().is_empty()
            || entry.holding.previous_proceeds.is_none()
            || !entry.holding.withdrawals.is_empty()
            || entry.holding.withdrawal_ingress.is_some()
        {
            return self.park(entry, "withdraw", "inconsistent saved outflow".into()).await;
        }
        let slice = crate::persistance::AcceptedWithdrawal::new(
            &WithdrawAccepted {
                outflow_id,
                amount,
                accepted_at: Some(at),
            },
            &entry.wrapper.receipt.request.collateral_asset,
            entry.holding.pool,
            self.destination(entry),
            now_ts(),
        )?;
        entry.holding.withdrawals.push(slice);
        entry.holding.open = None;
        entry.holding.last_note = None;
        if let Some(service) = &self.supply {
            let import = crate::persistance::HoldingAttempt::Imported(service.withdrawal_network());
            self.persist_holding(entry, ResultStatus::HeldAsShares, None, Some(import))
                .await?;
            if entry.holding.remaining() > Self::min_withdraw(entry) {
                return Ok(());
            }
        }
        self.finish_debit(entry).await
    }

    /// Saves the verified debit and releases a finished swap budget.
    async fn record_accepted(
        &self,
        entry: &mut HeldRow,
        accepted: WithdrawAccepted,
        intent: &SavedIntent,
    ) -> Result<(), String> {
        entry.holding.record_withdrawal(
            &accepted,
            &entry.wrapper.receipt.request.collateral_asset,
            intent.destination,
            now_ts(),
        )?;
        info!(
            event = "share_withdraw_accepted",
            liq_id = %entry.row.id,
            outflow_id = %accepted.outflow_id,
            amount = %Self::shown(entry, &accepted.amount),
            remaining = %Self::shown(entry, &entry.holding.remaining()),
            destination = %intent.destination,
            "[shares] 📤 withdraw accepted"
        );
        self.finish_debit(entry).await
    }

    async fn finish_debit(&self, entry: &mut HeldRow) -> Result<(), String> {
        entry.holding.open = None;
        entry.holding.last_note = None;
        if entry.holding.remaining() <= Self::min_withdraw(entry) {
            return self.release(entry).await;
        }
        self.save(entry).await
    }

    /// Clears the intent of a refused withdraw, and makes the row wait or parks it.
    /// A withdraw with an unknown outcome keeps its intent.
    async fn record_failure(&self, entry: &mut HeldRow, failure: WithdrawFailure) -> Result<(), String> {
        match after_failure(&failure) {
            AfterFailure::Retry { secs, note } => {
                entry.holding.open = None;
                warn!(liq_id = %entry.row.id, "[shares] {note}");
                self.wait(entry, &note, secs).await
            }
            AfterFailure::Park(note) => {
                entry.holding.open = None;
                self.park(entry, "withdraw", note).await
            }
            // Keeps the saved intent until the withdrawal can be reconciled.
            AfterFailure::Unknown => {
                warn!(liq_id = %entry.row.id, "[shares] withdraw outcome unknown: {failure:?}");
                Ok(())
            }
        }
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
