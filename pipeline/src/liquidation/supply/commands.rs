//! Validates and journals control requests without moving funds.
use super::{
    CLOCK_MARGIN_SECS, LEDGER_WINDOW_SECS, SupplyCommand, SupplyError, SupplyOperation, SupplyOperations, SupplyPhase,
    SupplyRequest, supply_lock,
};
use crate::persistance::sqlite::SqliteWalStore;
use crate::{outbound::driver::OperatorDecision, utils::now_ts};
use candid::Principal;
use futures::FutureExt;
use std::time::Duration;

const MAX_OPERATION_ID_LEN: usize = 64;
const MAX_AMOUNT_TEXT_LEN: usize = 100;

/// Carries only commands that change saved state while holding the pool lock.
enum SupplyUpdate {
    Recheck,
    Refunded { receipt: String },
    Resolve { decision: OperatorDecision },
}

pub(super) fn storage_error(error: anyhow::Error) -> SupplyError {
    if let Some(error) = error.downcast_ref::<SupplyError>() {
        return error.clone();
    }
    if let Some(crate::accounting::wallet::WalletHold::TraderBusy(_)) = error.downcast_ref() {
        return SupplyError::Invalid(error.to_string());
    }
    SupplyError::Storage(error.to_string())
}

/// Returns the saved request or admits a new one without waiting behind a pool worker.
pub(super) fn submit(
    wal: &SqliteWalStore,
    request: SupplyRequest,
    owner: Principal,
    lending: Principal,
    ic_url: &str,
) -> Result<SupplyOperation, SupplyError> {
    if request.action.uses_resupply() {
        return Err(SupplyError::Invalid("only automatic refills can spend Resupply".into()));
    }
    let Some(_guard) = supply_lock::acquire(request.pool).now_or_never() else {
        return match wal.supply_operation(&request.id).map_err(storage_error)? {
            Some(saved) if saved.request == request => Ok(saved),
            Some(_) => Err(SupplyError::Invalid("operation id belongs to another request".into())),
            None => Err(SupplyError::Busy),
        };
    };
    if request.amount.len() > MAX_AMOUNT_TEXT_LEN {
        return Err(SupplyError::Invalid("amount is too long".into()));
    }
    wal.insert_supply_operation(request, owner, lending, ic_url.to_owned())
        .map_err(storage_error)
}

impl SupplyOperations {
    /// Routes a validated request to submission, a status read, or a locked state update.
    pub async fn command(&self, command: SupplyCommand) -> Result<SupplyOperation, SupplyError> {
        let config = &self.ctx.config;
        command.check_target(config.liquidator_principal, config.lending_canister, &config.ic_url)?;
        let id = command.id().to_string();
        if id.len() > MAX_OPERATION_ID_LEN || uuid::Uuid::parse_str(&id).is_err() {
            return Err(SupplyError::Invalid("operation id must be a UUID".into()));
        }
        let update = match command {
            SupplyCommand::Submit { request, .. } => {
                return submit(
                    &self.wal,
                    request,
                    config.liquidator_principal,
                    config.lending_canister,
                    &config.ic_url,
                );
            }
            SupplyCommand::Status { .. } => return self.load_operation(&id),
            SupplyCommand::Recheck { .. } => SupplyUpdate::Recheck,
            SupplyCommand::Refunded { receipt, .. } => SupplyUpdate::Refunded { receipt },
            SupplyCommand::Resolve { decision, .. } => SupplyUpdate::Resolve { decision },
        };
        self.update_operation(&id, update).await
    }

    fn load_operation(&self, id: &str) -> Result<SupplyOperation, SupplyError> {
        self.wal
            .supply_operation(id)
            .map_err(storage_error)?
            .ok_or(SupplyError::NotFound)
    }

    async fn update_operation(&self, id: &str, update: SupplyUpdate) -> Result<SupplyOperation, SupplyError> {
        let pool = self.load_operation(id)?.request.pool;
        let _guard = supply_lock::acquire(pool).await;
        // Reloads after locking so a concurrent worker's saved phase is respected.
        let mut operation = self.load_operation(id)?;
        if !self.matches_config(&operation) {
            return Err(SupplyError::Invalid(
                "restore the original owner, network and Lending canister before reconciliation".into(),
            ));
        }
        match update {
            SupplyUpdate::Recheck => operation.recheck(),
            SupplyUpdate::Refunded { receipt } => operation.confirm_refund(receipt)?,
            SupplyUpdate::Resolve { decision } => self.resolve_review(&mut operation, decision).await?,
        }
        self.wal.save_supply_operation(&operation).map_err(storage_error)?;
        Ok(operation)
    }

    async fn resolve_review(
        &self,
        operation: &mut SupplyOperation,
        decision: OperatorDecision,
    ) -> Result<(), SupplyError> {
        let previous = operation.reviewed_phase()?.clone();
        match decision {
            OperatorDecision::Absent => {
                // Refuses absence while the original signed request may still execute.
                validate_absence(&previous, now_ts())?;
                operation.phase = SupplyPhase::Rejected {
                    reason: "operator confirmed no transfer/withdrawal occurred".into(),
                };
            }
            OperatorDecision::Landed { receipt } => {
                self.resolve_landed(operation, previous, receipt).await?;
            }
        }
        Ok(())
    }

    /// Resumes from a confirmed receipt without resending the transfer or withdrawal.
    async fn resolve_landed(
        &self,
        operation: &mut SupplyOperation,
        previous: SupplyPhase,
        receipt: String,
    ) -> Result<(), SupplyError> {
        if receipt.trim().is_empty() {
            return Err(SupplyError::Invalid("a confirmed receipt is required".into()));
        }
        operation.phase = match previous {
            SupplyPhase::Funding { profile, prepared, .. } => {
                let receipt = super::ledger_block(&receipt)?.to_string();
                let send = liquidium_pipeline_connectors::outbound::IcpSend::from_prepared(&prepared)
                    .map_err(SupplyError::Invalid)?;
                let subaccount = operation
                    .saved_deposit_subaccount(&send)
                    .map_err(SupplyError::Invalid)?
                    .to_vec();
                operation.restart_review();
                SupplyPhase::Crediting {
                    profile,
                    transfer: receipt,
                    subaccount,
                }
            }
            SupplyPhase::Withdrawing {
                profile,
                amount,
                expiry,
                ..
            } => {
                let id = operation
                    .withdrawal_ingress
                    .as_ref()
                    .ok_or_else(|| SupplyError::Invalid("missing withdrawal request ID".into()))?;
                let attempt = super::WithdrawalAttempt {
                    id,
                    key: crate::liquidation::supply_reservations::SupplyPositionKey {
                        profile,
                        pool: operation.request.pool,
                    },
                    destination: operation.owner,
                    amount: &amount,
                    shares_before: None,
                    token: None,
                    expiry: Some(expiry),
                };
                let accepted = self
                    .landed_withdrawal(attempt, &receipt)
                    .await
                    .map_err(SupplyError::Invalid)?;
                Self::apply_withdrawal(operation, Ok(accepted));
                if !matches!(operation.phase, SupplyPhase::Accepted { .. }) {
                    return Err(SupplyError::Invalid("outflow does not match the saved request".into()));
                }
                return Ok(());
            }
            _ => {
                return Err(SupplyError::Invalid(
                    "this phase has no pending funding or withdrawal to confirm".into(),
                ));
            }
        };
        Ok(())
    }
}

/// Refuses absence confirmation while the saved request can still execute.
pub(super) fn validate_absence(phase: &SupplyPhase, now: i64) -> Result<(), SupplyError> {
    match phase {
        SupplyPhase::Queued => Ok(()),
        SupplyPhase::Withdrawing { expiry, .. } => {
            if now <= *expiry as i64 + CLOCK_MARGIN_SECS {
                return Err(SupplyError::Invalid(
                    "wait until the saved withdrawal expires before resolving it as absent".into(),
                ));
            }
            Ok(())
        }
        SupplyPhase::Funding { prepared, .. } => {
            // Keeps an unreadable timestamp reserved instead of treating the transfer as expired.
            let expired = prepared
                .identity
                .parse::<u64>()
                .map(|nanos| {
                    now > Duration::from_nanos(nanos).as_secs() as i64 + LEDGER_WINDOW_SECS + CLOCK_MARGIN_SECS
                })
                .unwrap_or(false);
            if !expired {
                return Err(SupplyError::Invalid(
                    "funding may still land; recheck it or wait for its 24-hour ledger window before confirming absence"
                        .into(),
                ));
            }
            Ok(())
        }
        _ => Err(SupplyError::Invalid(
            "only an unconfirmed funding transfer or withdrawal can be declared absent".into(),
        )),
    }
}
