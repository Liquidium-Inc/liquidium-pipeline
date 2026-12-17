use super::*;

#[tokio::test]
async fn eligibility_uses_the_actual_callers_linked_profile_and_accepts_frozen_pools() {
    let mut agent = profile_agent(Some(profile()));
    expect_debts(&mut agent, vec![0, 0]);
    expect_pool(&mut agent, true, true);
    expect_position(&mut agent, 150, RAY);
    let snapshot = read_eligibility(agent, &Reservations::default(), Some(profile()), &[pool(), pool()]).await;
    assert_eq!(snapshot.profile, Ok(profile()));
    assert_eq!(snapshot.pools.len(), 1);
    let balance = snapshot.pools[&pool()].as_ref().unwrap();
    assert_eq!(balance.native, Nat::from(150u32));
    let budget = FundingBudget::new(config("supply"), HashMap::new(), snapshot);
    assert_eq!(
        budget.select(&candidate()).unwrap().funding,
        SelectedFunding::Supply { profile: profile() }
    );
}

#[tokio::test]
async fn missing_or_mismatched_profiles_stop_before_reading_positions() {
    let mut missing_agent = profile_agent(None);
    expect_pool(&mut missing_agent, true, false);
    let missing = read_eligibility(missing_agent, &Reservations::default(), None, &[pool()]).await;
    assert_eq!(missing.profile, Err(SupplyBlock::ProfileMissing));
    let mut mismatched_agent = profile_agent(Some(profile()));
    expect_pool(&mut mismatched_agent, true, false);
    let mismatch = read_eligibility(
        mismatched_agent,
        &Reservations::default(),
        Some(principal(77)),
        &[pool()],
    )
    .await;
    assert_eq!(
        mismatch.profile,
        Err(SupplyBlock::ProfileMismatch {
            expected: principal(77),
            actual: profile()
        })
    );
    let anonymous = read_supply_eligibility(
        &MockPipelineAgent::new(),
        &MockSharePositions::new(),
        &Reservations::default(),
        lending(),
        Principal::anonymous(),
        None,
        &[pool()],
    )
    .await;
    assert_eq!(anonymous.profile, Err(SupplyBlock::AnonymousCaller));
}

#[tokio::test]
async fn debt_in_any_position_disables_supply_before_position_reads() {
    let mut agent = profile_agent(Some(profile()));
    expect_debts(&mut agent, vec![0, 0, 1]);
    expect_pool(&mut agent, true, false);
    let snapshot = read_eligibility(agent, &Reservations::default(), None, &[pool()]).await;
    assert_eq!(snapshot.profile, Err(SupplyBlock::IndebtedProfile));
    assert!(snapshot.pools.is_empty());
}

#[tokio::test]
async fn held_or_unresolved_supply_and_unreadable_reservations_cannot_be_spent() {
    for failed in [false, true] {
        let mut agent = profile_agent(Some(profile()));
        expect_debts(&mut agent, vec![0]);
        expect_pool(&mut agent, true, false);
        expect_position(&mut agent, 100, RAY);
        let reservations = Reservations { busy: true, failed };
        let snapshot = read_eligibility(agent, &reservations, None, &[pool()]).await;
        assert_eq!(snapshot.profile, Ok(profile()));
        assert!(matches!(snapshot.pools[&pool()], Err(SupplyBlock::Unavailable(_))));
    }
}

#[tokio::test]
async fn missing_pools_and_empty_positions_are_not_funding() {
    let mut missing = profile_agent(Some(profile()));
    expect_debts(&mut missing, vec![0]);
    expect_pool(&mut missing, false, false);
    let snapshot = read_eligibility(missing, &Reservations::default(), None, &[pool()]).await;
    assert_eq!(snapshot.pools[&pool()], Err(SupplyBlock::PoolMissing));

    let mut agent = profile_agent(Some(profile()));
    expect_debts(&mut agent, vec![0]);
    expect_pool(&mut agent, true, false);
    expect_position(&mut agent, 0, RAY);
    let snapshot = read_eligibility(agent, &Reservations::default(), None, &[pool()]).await;
    assert_eq!(snapshot.pools[&pool()], Err(SupplyBlock::NoShares));
}

#[tokio::test]
async fn zero_index_normalizes_to_one_ray_for_legacy_positions() {
    let mut agent = profile_agent(Some(profile()));
    expect_debts(&mut agent, vec![0]);
    expect_pool(&mut agent, true, false);
    expect_position(&mut agent, 200, 0);
    let snapshot = read_eligibility(agent, &Reservations::default(), None, &[pool()]).await;
    let mut budget = FundingBudget::new(config("supply"), HashMap::new(), snapshot);
    let selection = budget.select(&candidate()).unwrap();
    budget.reserve(&candidate(), &selection).unwrap();
    assert_eq!(budget.select(&candidate()).unwrap().repayment.value, Nat::from(100u32));
}

#[tokio::test]
async fn query_failure_blocks_only_supply_and_never_registers_or_transfers() {
    let mut agent = profile_agent(Some(profile()));
    expect_pool(&mut agent, true, false);
    agent
        .expect_call_query::<FundingProfileStats>()
        .times(1)
        .returning(|_, _, _| Err("temporary failure".into()));
    let snapshot = read_eligibility(agent, &Reservations::default(), None, &[pool()]).await;
    assert!(matches!(snapshot.profile, Err(SupplyBlock::Unavailable(_))));
    let budget = FundingBudget::new(
        config("supply,wallet"),
        HashMap::from([(ledger(), Nat::from(102u32))]),
        snapshot,
    );
    assert_eq!(budget.select(&candidate()).unwrap().funding, SelectedFunding::Wallet);
}

#[tokio::test]
async fn legacy_display_positions_without_an_index_cannot_fund_rounded_supply_debits() {
    let mut agent = profile_agent(Some(profile()));
    expect_debts(&mut agent, vec![0]);
    expect_pool(&mut agent, true, false);
    expect_legacy_position(&mut agent);
    let snapshot = read_eligibility(agent, &Reservations::default(), None, &[pool()]).await;
    assert_eq!(snapshot.pools[&pool()], Err(SupplyBlock::MissingLendingIndex));
}

#[tokio::test(start_paused = true)]
async fn one_stalled_pool_does_not_discard_another_pools_funding() {
    use tokio::time::{Duration, Instant};

    let slow = principal(90);
    let deadline = Instant::now() + Duration::from_secs(10);
    let balances = super::super::eligibility::read_pool_balances(&[slow, pool()], deadline, |id| async move {
        if id == slow {
            std::future::pending::<()>().await;
        }
        Ok(SharePosition {
            ledger: ledger(),
            shares: 100u8.into(),
            native: 100u8.into(),
            lending_index: Some(RAY.into()),
        })
    })
    .await;
    assert_eq!(balances[&pool()].as_ref().unwrap().shares, 100u8);
    assert!(matches!(balances[&slow], Err(SupplyBlock::Unavailable(_))));
}
