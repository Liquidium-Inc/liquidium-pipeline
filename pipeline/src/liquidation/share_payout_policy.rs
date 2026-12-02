//! Decides whether a liquidation takes the seized collateral as supply shares.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use candid::{Nat, Principal};
use tracing::warn;

use crate::liquidation::liquidation_math::BPS_ONE;
use crate::liquidation::share_position_adapter::SharePositions;
use crate::utils::now_ts;

/// One liquidity read serves the candidates of one strategy cycle.
const LIQUIDITY_CACHE_SECS: i64 = 5;
/// How long a chosen token payout holds its part of the liquidity.
/// That is longer than a cycle and the liquidation that it starts; after it, the liquidity read shows the payout.
const RESERVATION_SECS: i64 = 30;

#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait SharePayoutPolicy: Send + Sync {
    /// True when the pool cannot pay `expected_seized` as tokens. The liquidation then asks for shares.
    async fn wants_shares(&self, collateral_pool: Principal, expected_seized: Nat) -> bool;
}

/// True when `available` is below `expected_seized` plus the margin, for example 104 against 100 with a 5% margin.
pub fn pool_cannot_pay(available: &Nat, expected_seized: &Nat, margin_bps: u32) -> bool {
    available.clone() * Nat::from(BPS_ONE) < expected_seized.clone() * Nat::from(BPS_ONE + u64::from(margin_bps))
}

/// Asks for shares when the pool's free liquidity does not cover the seized collateral plus a margin.
pub struct LiquidityPayoutPolicy {
    positions: Arc<dyn SharePositions>,
    margin_bps: u32,
    /// The last chain read of each pool, with its time. A reservation never changes it.
    cache: Mutex<HashMap<Principal, (i64, Nat)>>,
    /// The token payouts chosen in the last `RESERVATION_SECS`, with their time, by pool.
    reservations: Mutex<HashMap<Principal, Vec<(i64, Nat)>>>,
}

impl LiquidityPayoutPolicy {
    pub fn new(positions: Arc<dyn SharePositions>, margin_bps: u32) -> Self {
        Self {
            positions,
            margin_bps,
            cache: Mutex::new(HashMap::new()),
            reservations: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the pool's liquidity minus the token payouts that the strategy chose.
    /// Only payouts that the chain does not show yet count.
    async fn liquidity(&self, pool: Principal) -> Result<Nat, String> {
        let chain = self.chain_liquidity(pool).await?;
        let reserved = self.reserved(pool);
        Ok(if chain > reserved {
            chain - reserved
        } else {
            Nat::from(0u8)
        })
    }

    async fn chain_liquidity(&self, pool: Principal) -> Result<Nat, String> {
        let now = now_ts();
        if let Some((at, liquidity)) = self.cache.lock().expect("liquidity cache").get(&pool)
            && now - *at < LIQUIDITY_CACHE_SECS
        {
            return Ok(liquidity.clone());
        }
        let liquidity = self.positions.available_liquidity(pool).await?;
        self.cache
            .lock()
            .expect("liquidity cache")
            .insert(pool, (now, liquidity.clone()));
        Ok(liquidity)
    }

    /// Returns the sum of the pool's reservations that are younger than `RESERVATION_SECS`, and drops the older ones.
    fn reserved(&self, pool: Principal) -> Nat {
        let now = now_ts();
        let mut reservations = self.reservations.lock().expect("liquidity reservations");
        let held = reservations.entry(pool).or_default();
        held.retain(|(at, _)| now - *at < RESERVATION_SECS);
        held.iter()
            .fold(Nat::from(0u8), |sum, (_, amount)| sum + amount.clone())
    }

    fn reserve(&self, pool: Principal, amount: &Nat) {
        self.reservations
            .lock()
            .expect("liquidity reservations")
            .entry(pool)
            .or_default()
            .push((now_ts(), amount.clone()));
    }
}

#[async_trait]
impl SharePayoutPolicy for LiquidityPayoutPolicy {
    async fn wants_shares(&self, collateral_pool: Principal, expected_seized: Nat) -> bool {
        match self.liquidity(collateral_pool).await {
            Ok(available) => {
                let as_shares = pool_cannot_pay(&available, &expected_seized, self.margin_bps);
                if !as_shares {
                    // A token payout uses this liquidity. The next candidate of the cycle sees less.
                    self.reserve(collateral_pool, &expected_seized);
                }
                as_shares
            }
            Err(error) => {
                // Without a liquidity figure, the liquidation keeps the token payout.
                warn!(pool = %collateral_pool, "share payout check skipped: liquidity read failed: {error}");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::liquidation::share_position_adapter::MockSharePositions;

    fn nat(value: u64) -> Nat {
        Nat::from(value)
    }

    /// A policy whose pool reports `liquidity`, read exactly `reads` times.
    fn policy_with(liquidity: u64, reads: usize) -> LiquidityPayoutPolicy {
        let mut positions = MockSharePositions::new();
        positions
            .expect_available_liquidity()
            .times(reads)
            .returning(move |_| Ok(Nat::from(liquidity)));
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
        let policy = policy_with(50, 1);
        assert!(policy.wants_shares(Principal::anonymous(), nat(100)).await);
        // The second check uses the saved figure.
        assert!(!policy.wants_shares(Principal::anonymous(), nat(40)).await);
    }

    /// Two borrowers with the same collateral in one cycle: the pool can pay the first one only.
    #[tokio::test]
    async fn a_token_payout_uses_up_the_liquidity_for_the_next_candidate() {
        let policy = policy_with(100, 1);
        assert!(!policy.wants_shares(Principal::anonymous(), nat(60)).await);
        assert!(policy.wants_shares(Principal::anonymous(), nat(60)).await);
    }

    /// A reservation lasts across a new chain read that does not show its payout yet, and it ends after its time.
    #[tokio::test]
    async fn a_reservation_outlives_a_new_read_and_ends_after_its_time() {
        let policy = policy_with(100, 2);
        assert!(!policy.wants_shares(Principal::anonymous(), nat(60)).await);
        // The cache time runs out before the chain shows the payout.
        policy.cache.lock().unwrap().clear();
        assert!(policy.wants_shares(Principal::anonymous(), nat(60)).await);

        for (at, _) in policy.reservations.lock().unwrap().values_mut().flatten() {
            *at -= RESERVATION_SECS;
        }

        assert!(!policy.wants_shares(Principal::anonymous(), nat(60)).await);
    }

    #[tokio::test]
    async fn a_failed_liquidity_read_keeps_the_token_payout() {
        let mut positions = MockSharePositions::new();
        positions
            .expect_available_liquidity()
            .returning(|_| Err("query failed".to_string()));
        let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 500);
        assert!(!policy.wants_shares(Principal::anonymous(), nat(100)).await);
    }
}
