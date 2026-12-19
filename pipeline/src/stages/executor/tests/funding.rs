use super::*;

use crate::persistance::{LiquidationIntentStore, WalStore, sqlite::SqliteWalStore};
use crate::wal::decode_receipt_wrapper;

#[test]
fn legacy_requests_and_receipts_default_to_wallet_funding() {
    let request = icp_request();
    let mut legacy_request = serde_json::to_value(&request).unwrap();
    legacy_request.as_object_mut().unwrap().remove("funding");
    let restored: ExecutorRequest = serde_json::from_value(legacy_request.clone()).unwrap();
    assert_eq!(restored.funding, SelectedFunding::Wallet);
    assert_eq!(restored.liquidation, request.liquidation);
    assert_eq!(restored.min_collateral_amount, request.min_collateral_amount);

    let receipt = ExecutionReceipt::from_result(request, make_liquidation_result(42));
    let mut legacy_receipt = serde_json::to_value(&receipt).unwrap();
    legacy_receipt["request"] = legacy_request;
    let restored: ExecutionReceipt = serde_json::from_value(legacy_receipt).unwrap();
    assert_eq!(restored.request.funding, SelectedFunding::Wallet);
    assert_eq!(restored.liquidation_result, receipt.liquidation_result);
}

#[test]
fn selected_funding_round_trips_in_requests_and_receipts() {
    for funding in [
        SelectedFunding::Wallet,
        SelectedFunding::Supply {
            profile: lending_canister(),
        },
    ] {
        let mut request = icp_request();
        request.funding = funding;
        let restored: ExecutorRequest = serde_json::from_str(&serde_json::to_string(&request).unwrap()).unwrap();
        assert_eq!(restored.funding, funding);
        assert_eq!(restored.liquidation, request.liquidation);
        assert_eq!(restored.min_collateral_amount, request.min_collateral_amount);
        let receipt = ExecutionReceipt::from_result(request, make_liquidation_result(42));
        let restored: ExecutionReceipt = serde_json::from_str(&serde_json::to_string(&receipt).unwrap()).unwrap();
        assert_eq!(restored.request.funding, funding);
    }
}

#[test]
fn malformed_funding_never_defaults_to_wallet() {
    for funding in [
        serde_json::Value::Null,
        serde_json::json!("unknown"),
        serde_json::json!("Supply"),
        serde_json::json!({"Supply": {}}),
    ] {
        let mut request = serde_json::to_value(icp_request()).unwrap();
        request["funding"] = funding.clone();
        assert!(serde_json::from_value::<ExecutorRequest>(request).is_err(), "{funding}");
    }
}

#[tokio::test]
async fn wallet_only_configuration_holds_supply_before_calls_or_intent_writes() {
    let profile = Principal::self_authenticating(b"funding profile");
    for receiver in [None, Some(profile)] {
        let mut request = icp_request();
        request.funding = SelectedFunding::Supply { profile };
        request.liquidation.collateral_share_receiver = receiver;
        let mut executor = test_executor(MockPipelineAgent::new(), MockLiquidationIntentStore::new());
        executor.liquidation_funding = FundingConfig::parse(Some("wallet"), None, None, None).unwrap();
        executor.share_profile_unverified.store(true, Ordering::SeqCst);
        let receipts = executor.process(&vec![request]).await.unwrap();
        assert_eq!(receipts.len(), 1);
        assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
        assert!(receipts[0].liquidation_result.is_none());
        assert_eq!(receipts[0].request.funding, SelectedFunding::Supply { profile });
    }
}

#[tokio::test]
async fn a_held_supply_request_does_not_change_wallet_profile_rechecks() {
    let supply_profile = Principal::self_authenticating(b"supply profile");
    let wallet_profile = Principal::self_authenticating(b"wallet profile");
    let mut supply = icp_request();
    supply.funding = SelectedFunding::Supply {
        profile: supply_profile,
    };
    supply.liquidation.collateral_share_receiver = Some(supply_profile);
    let mut wallet = icp_request();
    wallet.liquidation.collateral_share_receiver = Some(wallet_profile);
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Option<Principal>>()
        .times(1)
        .returning(move |_, method, _| {
            assert_eq!(method, "get_wallet_profile");
            Ok(Some(wallet_profile))
        });
    agent
        .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
        .times(1)
        .returning(move |_, method, args| {
            assert_eq!(method, "liquidate_with_slippage");
            let (request, _) = Decode!(&args, LiquidationRequest, Nat).unwrap();
            assert_eq!(request.collateral_share_receiver, Some(wallet_profile));
            let mut result = make_liquidation_result(42);
            result.collateral_share_receiver = Some(wallet_profile);
            result.amounts.collateral_received = Nat::from(100u32);
            Ok(Ok(result))
        });
    let mut executor = test_executor(agent, accepting_intent_store(1));
    executor.liquidation_funding = FundingConfig::parse(Some("wallet"), None, None, None).unwrap();
    executor.share_profile_unverified.store(true, Ordering::SeqCst);
    let receipts = executor.process(&vec![supply, wallet]).await.unwrap();
    assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
    assert!(matches!(receipts[1].status, ExecutionStatus::Success));
    assert_eq!(receipts[1].liquidation_result.as_ref().unwrap().id, 42);
}

#[tokio::test]
async fn funding_choice_survives_intent_and_receipt_storage() {
    for funding in [
        SelectedFunding::Wallet,
        SelectedFunding::Supply {
            profile: lending_canister(),
        },
    ] {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
        let mut request = icp_request();
        request.funding = funding;
        store.create_submitting("intent", &request).await.unwrap();
        let saved = store.get_intent("intent").await.unwrap().unwrap();
        let restored: ExecutorRequest = serde_json::from_str(&saved.request_json).unwrap();
        assert_eq!(restored.funding, funding);
        let receipt = ExecutionReceipt::from_result(request, make_liquidation_result(42));
        store.mark_accepted("intent", "42", &receipt).await.unwrap();
        let saved = store.get_result("42").await.unwrap().unwrap();
        let restored = decode_receipt_wrapper(&saved).unwrap().unwrap();
        assert_eq!(restored.receipt.request.funding, funding);
    }
}
