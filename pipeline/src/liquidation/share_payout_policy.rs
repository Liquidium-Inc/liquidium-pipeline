//! Decides whether a liquidation takes the seized collateral as supply shares.
use std::collections::HashMap;
use std::sync::Arc;

use candid::{Nat, Principal};
use tracing::warn;

use crate::liquidation::liquidation_math::BPS_ONE;
use crate::liquidation::share_position_adapter::SharePositions;
use crate::utils::nat_saturating_sub;

/// True when `available` is below `expected_seized` plus the margin, for example 104 against 100 with a 5% margin.
pub fn pool_cannot_pay(available: &Nat, expected_seized: &Nat, margin_bps: u32) -> bool {
    available.clone() * Nat::from(BPS_ONE) < expected_seized.clone() * Nat::from(BPS_ONE + u64::from(margin_bps))
}

/// Asks for shares when the pool's free liquidity does not cover the seized collateral plus a margin.
pub struct LiquidityPayoutPolicy {
    positions: Arc<dyn SharePositions>,
    margin_bps: u32,
}

impl LiquidityPayoutPolicy {
    pub fn new(positions: Arc<dyn SharePositions>, margin_bps: u32) -> Self {
        Self { positions, margin_bps }
    }

    /// Returns an empty budget for one strategy pass.
    /// The budget reads a pool from the chain the first time that the pass asks about it.
    pub fn start_pass(&self) -> LiquidityBudget<'_> {
        LiquidityBudget {
            policy: self,
            left: HashMap::new(),
        }
    }
}

/// The liquidity that each collateral pool can still pay as tokens in one strategy pass.
/// The liquidations of a pass run after the pass, so the chain does not show its payouts yet.
pub struct LiquidityBudget<'a> {
    policy: &'a LiquidityPayoutPolicy,
    left: HashMap<Principal, Nat>,
}

impl LiquidityBudget<'_> {
    /// True when the pool cannot pay `expected_seized` as tokens. The liquidation then asks for shares.
    /// A token payout is subtracted from the budget of its pool, so the next candidate on that pool sees less.
    pub async fn wants_shares(&mut self, pool: Principal, expected_seized: &Nat) -> bool {
        let available = match self.left.get(&pool) {
            Some(left) => left.clone(),
            None => match self.policy.positions.available_liquidity(pool).await {
                Ok(liquidity) => liquidity,
                Err(error) => {
                    // Without a liquidity figure, the liquidation keeps the token payout.
                    warn!(%pool, "share payout check skipped: liquidity read failed: {error}");
                    return false;
                }
            },
        };
        let as_shares = pool_cannot_pay(&available, expected_seized, self.policy.margin_bps);
        let left = if as_shares {
            available
        } else {
            nat_saturating_sub(&available, expected_seized)
        };
        self.left.insert(pool, left);
        as_shares
    }
}

#[cfg(test)]
mod tests {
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

    #[test]
    fn the_margin_decides_at_the_boundary() {
        assert!(pool_cannot_pay(&nat(0), &nat(100), 500));
        assert!(pool_cannot_pay(&nat(104), &nat(100), 500));
        assert!(!pool_cannot_pay(&nat(105), &nat(100), 500));
        assert!(!pool_cannot_pay(&nat(1_000), &nat(100), 500));
    }

    #[tokio::test]
    async fn an_empty_pool_gets_a_share_payout_and_a_liquid_pool_does_not() {
        let policy = policy_reading(&[50]);
        let mut budget = policy.start_pass();
        assert!(budget.wants_shares(Principal::anonymous(), &nat(100)).await);
        // A share payout takes nothing from the budget, and the second check uses the figure of the first read.
        assert!(!budget.wants_shares(Principal::anonymous(), &nat(40)).await);
    }

    /// Two borrowers with the same collateral in one pass: the pool can pay the first one only.
    #[tokio::test]
    async fn a_token_payout_uses_up_the_liquidity_for_the_next_candidate() {
        let policy = policy_reading(&[100]);
        let mut budget = policy.start_pass();
        assert!(!budget.wants_shares(Principal::anonymous(), &nat(60)).await);
        assert!(budget.wants_shares(Principal::anonymous(), &nat(60)).await);
    }

    /// The next pass reads the chain again, which shows the payout of the last pass.
    /// So that payout is not subtracted a second time.
    #[tokio::test]
    async fn each_pass_starts_from_the_chain() {
        let policy = policy_reading(&[100, 40]);
        let mut first = policy.start_pass();
        assert!(!first.wants_shares(Principal::anonymous(), &nat(60)).await);

        let mut next = policy.start_pass();
        assert!(!next.wants_shares(Principal::anonymous(), &nat(30)).await);
    }

    #[tokio::test]
    async fn a_failed_liquidity_read_keeps_the_token_payout() {
        let mut positions = MockSharePositions::new();
        positions
            .expect_available_liquidity()
            .returning(|_| Err("query failed".to_string()));
        let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 500);
        let mut budget = policy.start_pass();
        assert!(!budget.wants_shares(Principal::anonymous(), &nat(100)).await);
    }
}
