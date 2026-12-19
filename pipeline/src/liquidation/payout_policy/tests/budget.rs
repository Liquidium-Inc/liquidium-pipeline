use super::*;

#[test]
fn token_payout_reserves_gross_liquidity_and_shares_leave_it_available() {
    let gross = Nat::from(100u32);
    let mut budget = collateral(200);
    let tokens = budget.select(pool(), &gross, true, 500, Some(profile())).unwrap();
    budget.reserve(pool(), &gross, tokens).unwrap();
    let shares = budget.select(pool(), &gross, true, 500, Some(profile())).unwrap();
    assert_eq!(shares, PayoutSelection::Shares { profile: profile() });
    budget.reserve(pool(), &gross, shares).unwrap();
    assert_eq!(
        budget.select(pool(), &gross, false, 500, None),
        Ok(PayoutSelection::Tokens)
    );
    budget.reserve(pool(), &gross, PayoutSelection::Tokens).unwrap();
    assert_eq!(
        budget.reserve(pool(), &gross, PayoutSelection::Tokens),
        Err(PayoutSelectionError::BudgetChanged)
    );
}

#[tokio::test]
async fn failed_and_unread_pools_report_the_reason_without_becoming_zero_liquidity() {
    let mut positions = MockSharePositions::new();
    positions.expect_available_liquidity().times(1).returning(|requested| {
        assert_eq!(requested, pool());
        Err("read timed out".into())
    });
    let mut failed = CollateralBudget::read(&positions, &[pool(), pool()]).await;
    let mut unread = CollateralBudget::new(HashMap::new());
    let gross = Nat::from(100u32);
    for (budget, reason) in [
        (&mut failed, LiquidityBudgetError::ReadFailed("read timed out".into())),
        (&mut unread, LiquidityBudgetError::NotRead),
    ] {
        let expected = PayoutSelectionError::Unavailable { pool: pool(), reason };
        assert_eq!(
            budget.select(pool(), &gross, true, 500, Some(profile())),
            Err(expected.clone())
        );
        assert_eq!(budget.reserve(pool(), &gross, PayoutSelection::Tokens), Err(expected));
    }
    assert_eq!(
        collateral(0).select(pool(), &gross, true, 500, Some(profile())),
        Ok(PayoutSelection::Shares { profile: profile() }),
    );
}

#[tokio::test]
async fn selecting_a_token_payout_does_not_reserve_until_the_candidate_is_accepted() {
    let mut positions = MockSharePositions::new();
    positions.expect_available_liquidity().times(1).returning(|requested| {
        assert_eq!(requested, pool());
        Ok(Nat::from(100u32))
    });
    let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 500);
    let mut budget = CollateralBudget::default();
    let gross = Nat::from(60u32);
    assert_eq!(
        policy.select(&mut budget, pool(), &gross, profile()).await,
        Ok(PayoutSelection::Tokens)
    );
    assert_eq!(
        policy.select(&mut budget, pool(), &gross, profile()).await,
        Ok(PayoutSelection::Tokens)
    );
    budget.reserve(pool(), &gross, PayoutSelection::Tokens).unwrap();
    assert_eq!(
        policy.select(&mut budget, pool(), &gross, profile()).await,
        Ok(PayoutSelection::Shares { profile: profile() }),
    );
}
