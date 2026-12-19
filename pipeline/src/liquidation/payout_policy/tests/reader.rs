use super::*;
use crate::liquidation::funding_policy::SelectedFunding;

#[tokio::test]
async fn an_empty_pool_gets_a_share_payout_and_a_liquid_pool_does_not() {
    let policy = policy_reading(&[50]);
    let mut budget = CollateralBudget::default();
    let profile = Principal::anonymous();
    assert_eq!(
        policy
            .select(&mut budget, Principal::anonymous(), &nat(100), profile)
            .await,
        Ok(PayoutSelection::Shares { profile }),
    );
    assert_eq!(
        policy
            .select(&mut budget, Principal::anonymous(), &nat(40), profile)
            .await,
        Ok(PayoutSelection::Tokens),
    );
    assert_eq!(
        policy
            .select(&mut budget, Principal::management_canister(), &nat(0), profile)
            .await,
        Ok(PayoutSelection::Tokens),
    );
}

#[tokio::test]
async fn a_token_payout_uses_up_the_liquidity_for_the_next_candidate() {
    let policy = policy_reading(&[100]);
    let mut budget = CollateralBudget::default();
    let pool = Principal::anonymous();
    assert_eq!(
        policy.select(&mut budget, pool, &nat(60), pool).await,
        Ok(PayoutSelection::Tokens),
    );
    budget.reserve(pool, &nat(60), PayoutSelection::Tokens).unwrap();
    assert_eq!(
        policy.select(&mut budget, pool, &nat(60), pool).await,
        Ok(PayoutSelection::Shares { profile: pool }),
    );
}

#[tokio::test]
async fn each_pass_starts_from_the_chain() {
    let policy = policy_reading(&[100, 40]);
    let pool = Principal::anonymous();
    let mut first = CollateralBudget::default();
    assert_eq!(
        policy.select(&mut first, pool, &nat(60), pool).await,
        Ok(PayoutSelection::Tokens)
    );
    first.reserve(pool, &nat(60), PayoutSelection::Tokens).unwrap();

    let mut next = CollateralBudget::default();
    assert_eq!(
        policy.select(&mut next, pool, &nat(30), pool).await,
        Ok(PayoutSelection::Tokens)
    );
}

#[tokio::test]
async fn a_failed_liquidity_read_reports_unknown_liquidity() {
    let mut positions = MockSharePositions::new();
    positions
        .expect_available_liquidity()
        .returning(|_| Err("query failed".to_string()));
    let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 500);
    let mut budget = CollateralBudget::default();
    let pool = Principal::anonymous();
    assert_eq!(
        policy.select(&mut budget, pool, &nat(100), pool).await,
        Err(PayoutSelectionError::Unavailable {
            pool,
            reason: LiquidityBudgetError::ReadFailed("query failed".into()),
        }),
    );
}

#[tokio::test]
async fn a_failed_read_keeps_wallet_tokens_but_holds_a_supply_payout() {
    let mut positions = MockSharePositions::new();
    positions
        .expect_available_liquidity()
        .times(2)
        .returning(|_| Err("query failed".into()));
    let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 500);
    let pool = Principal::anonymous();
    let mut budget = CollateralBudget::default();
    assert_eq!(
        policy
            .select_for_funding(&mut budget, pool, &nat(100), Some(pool), SelectedFunding::Wallet)
            .await,
        Ok(None),
    );
    assert!(matches!(
        policy
            .select_for_funding(
                &mut budget,
                pool,
                &nat(100),
                Some(pool),
                SelectedFunding::Supply { profile: pool }
            )
            .await,
        Err(PayoutSelectionError::Unavailable { .. })
    ));
}

#[tokio::test]
async fn a_failed_wallet_read_is_retried_for_a_later_candidate_in_the_same_pass() {
    let mut positions = MockSharePositions::new();
    let mut sequence = mockall::Sequence::new();
    positions
        .expect_available_liquidity()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Err("query failed".into()));
    positions
        .expect_available_liquidity()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_| Ok(Nat::from(0u8)));
    let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 500);
    let mut budget = CollateralBudget::default();
    let pool = Principal::anonymous();
    assert_eq!(
        policy.select(&mut budget, pool, &nat(100), pool).await,
        Err(PayoutSelectionError::Unavailable {
            pool,
            reason: LiquidityBudgetError::ReadFailed("query failed".into()),
        }),
    );
    assert_eq!(
        policy.select(&mut budget, pool, &nat(100), pool).await,
        Ok(PayoutSelection::Shares { profile: pool }),
    );
}

#[tokio::test]
async fn collateral_liquidity_reads_reuse_the_existing_adapter_and_deduplicate_pools() {
    let mut positions = MockSharePositions::new();
    positions.expect_available_liquidity().times(1).returning(|requested| {
        assert_eq!(requested, pool());
        Ok(Nat::from(200u32))
    });
    let budget = CollateralBudget::read(&positions, &[pool(), pool()]).await;
    assert_eq!(
        budget.select(pool(), &Nat::from(100u32), true, 500, None),
        Ok(PayoutSelection::Tokens)
    );
}
