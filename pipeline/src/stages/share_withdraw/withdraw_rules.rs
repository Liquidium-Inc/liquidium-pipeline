//! The pure decisions of the withdraw step: how much to withdraw, and what to do after a failed call.
use super::*;

/// What the withdraw step does with a row that has no open withdraw.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum WithdrawStep {
    /// The row has nothing more to withdraw. It goes to the swap.
    Release,
    /// The pool cannot pay now. The step tries again later, for this reason.
    Wait(&'static str),
    /// The position holds no more than the least withdraw, but the row still expects more.
    /// An operator must look at the row.
    ParkShortPosition,
    /// The step withdraws this amount.
    Withdraw(Nat),
}

/// The facts that `next_withdraw` decides from. All amounts are in native units of the collateral.
pub(super) struct WithdrawInputs {
    /// What the row still has in the position.
    pub(super) remaining: Nat,
    /// The least withdraw that the step sends.
    pub(super) min_withdraw: Nat,
    /// What the pool can pay now.
    pub(super) liquidity: Nat,
    /// The value of the whole position now. Other held rows of the pool can have shares in it too.
    pub(super) position_value: Nat,
}

pub(super) const NO_FREE_LIQUIDITY: &str = "the pool has no free liquidity";

/// Returns the next step for a row without an open withdraw.
/// The rules go in order, and the first rule that matches decides.
pub(super) fn next_withdraw(input: &WithdrawInputs) -> WithdrawStep {
    let WithdrawInputs {
        remaining,
        min_withdraw,
        liquidity,
        position_value,
    } = input;

    // Rule 1: what is left is not more than the least withdraw. The row goes to the swap.
    if remaining <= min_withdraw {
        return WithdrawStep::Release;
    }
    // Rule 2: the position cannot pay the least withdraw, but the row still expects more. More liquidity does not help.
    // The step runs only while the pool has no open withdraw, so the position is not between two withdraws.
    if position_value <= min_withdraw {
        return WithdrawStep::ParkShortPosition;
    }
    // Rule 3: the pool cannot pay the least withdraw.
    if liquidity <= min_withdraw {
        return WithdrawStep::Wait(NO_FREE_LIQUIDITY);
    }
    // Caps every withdraw at the recorded remaining amount; surplus stays supplied.
    WithdrawStep::Withdraw(remaining.clone().min(liquidity.clone()).min(position_value.clone()))
}

/// What the withdraw step does after a call that the canister did not accept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum AfterFailure {
    /// The call did not run. The step tries again after `secs`, for the reason in `note`.
    Retry { secs: i64, note: String },
    /// The call did not run, and the reason does not pass. An operator must look at the row.
    Park(String),
    /// The step does not know if the call ran.
    Unknown,
}

/// Returns what the step does after a failed withdraw call.
/// The rules go in order, and the first rule that matches decides.
pub(super) fn after_failure(failure: &WithdrawFailure) -> AfterFailure {
    match failure {
        // Rule 1: a certified reject, for example no liquidity at the time of the call. The position did not change.
        WithdrawFailure::NotExecuted(reason) => AfterFailure::Retry {
            secs: RETRY_SECS,
            note: format!("the canister rejected the withdraw: {reason}"),
        },
        // Rule 2: a refusal that can pass. The position did not change.
        WithdrawFailure::Refused(
            error @ (ProtocolError::NoLiquidity | ProtocolError::PoolFrozen | ProtocolError::HealthFactorTooLow),
        ) => AfterFailure::Retry {
            secs: REFUSED_RETRY_SECS,
            note: format!("the canister refused the withdraw: {error:?}"),
        },
        // Rule 3: any other refusal needs an operator. The position did not change.
        WithdrawFailure::Refused(error) => AfterFailure::Park(format!("the canister refused the withdraw: {error:?}")),
        // Rule 4: a transport error or an unreadable reply. The call possibly ran.
        WithdrawFailure::Ambiguous(_) => AfterFailure::Unknown,
    }
}
