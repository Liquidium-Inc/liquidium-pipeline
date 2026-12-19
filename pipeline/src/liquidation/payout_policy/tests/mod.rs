use std::collections::HashMap;
use std::sync::Arc;

use candid::{Nat, Principal};

use super::policy::pool_cannot_pay;
use super::*;
use crate::liquidation::share_position_adapter::MockSharePositions;

fn nat(value: u64) -> Nat {
    Nat::from(value)
}

/// A policy whose pools report the `reads` figures, one chain read for each, in that order.
fn policy_reading(reads: &[u64]) -> LiquidityPayoutPolicy {
    let mut positions = MockSharePositions::new();
    let mut sequence = mockall::Sequence::new();
    for &liquidity in reads {
        positions
            .expect_available_liquidity()
            .times(1)
            .in_sequence(&mut sequence)
            .returning(move |_| Ok(Nat::from(liquidity)));
    }
    LiquidityPayoutPolicy::new(Arc::new(positions), 500)
}

mod budget;
mod reader;
mod selection;

fn pool() -> Principal {
    Principal::self_authenticating([2])
}

fn profile() -> Principal {
    Principal::self_authenticating([1])
}

fn collateral(liquidity: u32) -> CollateralBudget {
    CollateralBudget::new(HashMap::from([(
        pool(),
        PoolLiquidity::Available {
            remaining: Nat::from(liquidity),
        },
    )]))
}
