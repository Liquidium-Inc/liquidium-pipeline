use super::*;

#[tokio::test]
async fn shared_reader_decodes_native_index_into_optional_metadata_for_both_consumers() {
    let mut agent = MockPipelineAgent::new();
    expect_position(&mut agent, 100, RAY * 3 / 2);
    let position = read_position(agent).await;
    assert_eq!(position.ledger, ledger());
    assert_eq!(position.native, Nat::from(150u32));
    assert_eq!(position.shares, Nat::from(100u32));
    assert_eq!(position.lending_index, Some(Nat::from(RAY * 3 / 2)));
}

#[tokio::test]
async fn shared_reader_keeps_legacy_display_and_withdrawal_balances_readable() {
    let mut agent = MockPipelineAgent::new();
    expect_legacy_position(&mut agent);
    let position = read_position(agent).await;
    assert_eq!(position.ledger, ledger());
    assert_eq!(position.native, Nat::from(150u32));
    assert_eq!(position.shares, Nat::from(100u32));
    assert_eq!(position.lending_index, None);
}

#[tokio::test]
async fn shared_reader_keeps_missing_positions_at_zero_without_inventing_an_index() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Option<LendingPositionView>>()
        .times(1)
        .returning(|_, _, _| Ok(None));
    let position = read_position(agent).await;
    assert_eq!(position.ledger, ledger());
    assert_eq!(position.native, Nat::from(0u8));
    assert_eq!(position.shares, Nat::from(0u8));
    assert_eq!(position.lending_index, None);
}
