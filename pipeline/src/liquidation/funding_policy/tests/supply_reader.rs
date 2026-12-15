use super::*;
use crate::liquidation::supply_adapter::{SupplyAccountError, SupplyQueryError, read_supply_account};

#[tokio::test]
async fn shared_supply_account_reads_fresh_data_on_each_call_without_registering() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Vec<LendingSupplyPool>>()
        .times(2)
        .returning(|_, method, _| {
            assert_eq!(method, "list_pools");
            Ok(vec![LendingSupplyPool {
                principal: pool(),
                asset_type: AssetType::CkAsset(ledger()),
                frozen: false,
            }])
        });
    let mut sequence = mockall::Sequence::new();
    agent
        .expect_call_query::<Option<Principal>>()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_, _, _| Ok(None));
    agent
        .expect_call_query::<Option<Principal>>()
        .times(1)
        .in_sequence(&mut sequence)
        .returning(|_, _, _| Ok(Some(profile())));
    let first = read_supply_account(&agent, lending(), caller()).await.unwrap();
    let second = read_supply_account(&agent, lending(), caller()).await.unwrap();
    assert_eq!(first.profile, None);
    assert_eq!(second.profile, Some(profile()));
    assert_eq!(first.pools[0].principal, pool());
    assert_eq!(second.pools[0].principal, pool());
}

#[tokio::test]
async fn missing_profiles_keep_displayable_pools_with_zero_positions() {
    let mut agent = profile_agent(None);
    expect_pool(&mut agent, true, true);
    let account = read_supply_account(&agent, lending(), caller()).await.unwrap();
    let position = account
        .position(&MockSharePositions::new(), pool(), ledger())
        .await
        .unwrap();
    assert_eq!(account.profile, None);
    assert!(account.pools[0].frozen);
    assert_eq!(position.ledger, ledger());
    assert_eq!(position.native, Nat::from(0u8));
    assert_eq!(position.shares, Nat::from(0u8));
}

#[tokio::test]
async fn position_query_failures_remain_per_pool_and_do_not_discard_account_metadata() {
    let mut agent = profile_agent(Some(profile()));
    expect_pool(&mut agent, true, false);
    let account = read_supply_account(&agent, lending(), caller()).await.unwrap();
    let mut positions = MockSharePositions::new();
    positions
        .expect_position()
        .times(1)
        .returning(|owner, requested_pool, requested_ledger| {
            assert_eq!((owner, requested_pool, requested_ledger), (profile(), pool(), ledger()));
            Err("position query failed".into())
        });
    assert_eq!(
        account.position(&positions, pool(), ledger()).await,
        Err(SupplyQueryError::Query("position query failed".into()))
    );
    assert_eq!(account.profile, Some(profile()));
    assert_eq!(account.pools[0].principal, pool());
}

#[tokio::test]
async fn pool_discovery_errors_are_typed_and_stop_before_position_queries() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Vec<LendingSupplyPool>>()
        .times(1)
        .returning(|_, _, _| Err("pools unavailable".into()));
    let error = read_supply_account(&agent, lending(), caller()).await.unwrap_err();
    assert_eq!(error, SupplyAccountError::Pools("pools unavailable".into()));
}

#[tokio::test]
async fn profile_discovery_errors_stay_distinct_from_pool_errors() {
    let mut agent = MockPipelineAgent::new();
    expect_pool(&mut agent, true, false);
    agent
        .expect_call_query::<Option<Principal>>()
        .times(1)
        .returning(|_, _, _| Err("profile unavailable".into()));
    let error = read_supply_account(&agent, lending(), caller()).await.unwrap_err();
    assert!(matches!(error, SupplyAccountError::Profile(_)));
}
