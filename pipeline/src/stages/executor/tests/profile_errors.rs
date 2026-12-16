use super::*;

use std::{sync::atomic::AtomicUsize, time::Duration};

use crate::liquidation::share_profile_adapter::liquidation_profile_error;

use candid::CandidType;
use serde::de::DeserializeOwned;

/// Leaves the first profile query pending and answers later queries, while accepting liquidation calls.
struct PendingProfileAgent {
    queries: AtomicUsize,
    submitted: std::sync::Mutex<Vec<Option<Principal>>>,
    profile: Principal,
}

#[async_trait]
impl PipelineAgent for PendingProfileAgent {
    async fn call_query_raw(&self, _: &Principal, _: &str, _: Vec<u8>) -> Result<Vec<u8>, String> {
        panic!("unused by profile tests")
    }

    async fn call_query<R: CandidType + DeserializeOwned + 'static>(
        &self,
        _: &Principal,
        method: &str,
        _: Vec<u8>,
    ) -> Result<R, String> {
        assert_eq!(method, "get_wallet_profile");
        if self.queries.fetch_add(1, Ordering::SeqCst) == 0 {
            std::future::pending::<()>().await;
        }
        let reply = Encode!(&Some(self.profile)).unwrap();
        Decode!(&reply, R).map_err(|error| error.to_string())
    }

    async fn call_query_tuple<R: CandidType + DeserializeOwned + 'static>(
        &self,
        _: &Principal,
        _: &str,
        _: Vec<u8>,
    ) -> Result<R, String> {
        panic!("unused by profile tests")
    }

    async fn call_update_raw(&self, _: &Principal, method: &str, arg: Vec<u8>) -> Result<Vec<u8>, String> {
        assert_eq!(method, "liquidate_with_slippage");
        let (request, _) = Decode!(&arg, LiquidationRequest, Nat).unwrap();
        self.submitted.lock().unwrap().push(request.collateral_share_receiver);
        Encode!(&Ok::<_, ProtocolError>(make_liquidation_result(42))).map_err(|error| error.to_string())
    }

    async fn call_update_via_proxy_raw(
        &self,
        _: &Principal,
        _: &Principal,
        _: &str,
        _: Vec<u8>,
        _: Nat,
    ) -> Result<Vec<u8>, String> {
        panic!("unused by profile tests")
    }

    fn agent(&self) -> ic_agent::Agent {
        panic!("unused by profile tests")
    }
}

fn request_has_share_payout(arg: &[u8]) -> bool {
    Decode!(arg, LiquidationRequest, Nat)
        .unwrap()
        .0
        .collateral_share_receiver
        .is_some()
}

fn accept_token_liquidations(agent: &mut MockPipelineAgent, count: usize) {
    agent
        .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
        .withf(|_, _, arg| !request_has_share_payout(arg))
        .times(count)
        .returning(|_, _, _| Ok(Ok(make_liquidation_result(43))));
}

async fn assert_only_share_submissions_stop(
    executor: &BasicExecutor<MockPipelineAgent, MockLiquidationIntentStore>,
    shares: ExecutorRequest,
) {
    let receipts = executor.process(&vec![shares, icp_request()]).await.unwrap();
    assert!(matches!(receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
    assert!(receipts[0].liquidation_result.is_none());
    assert!(matches!(receipts[1].status, ExecutionStatus::Success));
    let receipts = executor.process(&vec![icp_request()]).await.unwrap();
    assert!(matches!(receipts[0].status, ExecutionStatus::Success));
    assert!(executor.share_submissions_stopped());
}

#[tokio::test(start_paused = true)]
async fn a_hanging_profile_recheck_does_not_delay_token_submission_and_times_out_for_shares() {
    for token_first in [false, true] {
        let profile = Principal::management_canister();
        let agent = PendingProfileAgent {
            queries: AtomicUsize::new(0),
            submitted: std::sync::Mutex::new(Vec::new()),
            profile,
        };
        let accepted = Arc::new(AtomicUsize::new(0));
        let saved = accepted.clone();
        let mut intents = MockLiquidationIntentStore::new();
        // Only the token request and the later share request write an intent. A share request that waits writes none.
        intents.expect_create_submitting().times(2).returning(|_, _| Ok(()));
        intents.expect_mark_accepted().times(2).returning(move |_, _, _| {
            saved.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });
        intents.expect_mark_failed().times(0);
        let executor = test_executor(agent, intents);
        executor.share_profile_unverified.store(true, Ordering::SeqCst);
        let token = icp_request();
        let mut shares = token.clone();
        shares.liquidation.collateral_share_receiver = Some(profile);
        let batch = if token_first {
            vec![token, shares.clone(), shares.clone()]
        } else {
            vec![shares.clone(), shares.clone(), token]
        };
        let process = executor.process(&batch);
        tokio::pin!(process);
        assert!(futures::poll!(process.as_mut()).is_pending());
        assert_eq!(*executor.agent.submitted.lock().unwrap(), vec![None]);
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "the token receipt is already durable"
        );
        assert_eq!(
            executor.agent.queries.load(Ordering::SeqCst),
            1,
            "share requests share one query"
        );

        tokio::time::advance(Duration::from_secs(10)).await;
        let receipts = process.await.unwrap();
        for (request, receipt) in batch.iter().zip(&receipts) {
            assert_eq!(receipt.request.liquidation, request.liquidation);
            if request.liquidation.collateral_share_receiver.is_some() {
                assert!(matches!(receipt.status, ExecutionStatus::FailedLiquidation(_)));
                assert!(receipt.liquidation_result.is_none());
            } else {
                assert!(matches!(receipt.status, ExecutionStatus::Success));
            }
        }
        assert!(executor.share_profile_unverified());
        assert!(!executor.share_submissions_stopped());

        let receipts = executor.process(&vec![shares]).await.unwrap();
        assert!(matches!(receipts[0].status, ExecutionStatus::Success));
        assert_eq!(*executor.agent.submitted.lock().unwrap(), vec![None, Some(profile)]);
        assert_eq!(executor.agent.queries.load(Ordering::SeqCst), 2);
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        assert!(!executor.share_profile_unverified());
    }
}

#[tokio::test]
async fn a_confirmed_profile_recheck_failure_stops_only_share_submissions_until_restart() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Option<Principal>>()
        .times(1)
        .returning(|_, _, _| Ok(None));
    accept_token_liquidations(&mut agent, 2);
    let mut intents = MockLiquidationIntentStore::new();
    intents.expect_create_submitting().times(2).returning(|_, _| Ok(()));
    intents.expect_mark_accepted().times(2).returning(|_, _, _| Ok(()));
    intents.expect_mark_failed().never();
    let watchdog = Arc::new(RecordingWatchdog::default());
    let executor = test_executor(agent, intents).with_watchdog(watchdog.clone());
    executor.share_profile_unverified.store(true, Ordering::SeqCst);
    let mut shares = icp_request();
    shares.liquidation.collateral_share_receiver = Some(Principal::management_canister());

    assert_only_share_submissions_stop(&executor, shares).await;
    assert_eq!(
        *watchdog.0.lock().unwrap(),
        vec![("share-profile".to_string(), "share_profile_setup".to_string())]
    );
}

#[tokio::test]
async fn profile_refusals_stop_only_share_submissions_without_parsing_messages() {
    for error in [ProtocolError::ProfileNotFound, ProtocolError::InvalidTargetPrincipal] {
        let mut agent = MockPipelineAgent::new();
        let refusal = error.clone();
        agent
            .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
            .withf(|_, _, arg| request_has_share_payout(arg))
            .times(1)
            .returning(move |_, _, _| Ok(Err(refusal.clone())));
        accept_token_liquidations(&mut agent, 2);
        let mut intents = MockLiquidationIntentStore::new();
        intents.expect_create_submitting().times(3).returning(|_, _| Ok(()));
        intents.expect_mark_failed().times(1).returning(|_, _, _, _| Ok(()));
        intents.expect_mark_accepted().times(2).returning(|_, _, _| Ok(()));
        let executor = test_executor(agent, intents);
        let mut request = icp_request();
        request.liquidation.collateral_share_receiver = Some(Principal::management_canister());
        let receipts = executor.process(&vec![request.clone()]).await.unwrap();
        assert!(
            matches!(&receipts[0].status, ExecutionStatus::ShareProfileSetupError(ShareProfileError::Refused(reason)) if reason == &error)
        );
        assert_only_share_submissions_stop(&executor, request).await;
    }
}

/// Stops later share requests after a profile refusal and keeps token requests running in the same batch.
#[tokio::test]
async fn a_profile_refusal_stops_the_next_share_request_and_allows_tokens_in_the_same_batch() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
        .withf(|_, _, arg| request_has_share_payout(arg))
        .times(1)
        .returning(|_, _, _| Ok(Err(ProtocolError::ProfileNotFound)));
    accept_token_liquidations(&mut agent, 1);
    let mut intents = MockLiquidationIntentStore::new();
    intents.expect_create_submitting().times(2).returning(|_, _| Ok(()));
    intents.expect_mark_accepted().times(1).returning(|_, _, _| Ok(()));
    intents.expect_mark_failed().times(1).returning(|_, id, _, _| {
        assert_eq!(id, None, "no call ran, so no liquidation id exists");
        Ok(())
    });
    let executor = test_executor(agent, intents);
    let mut request = icp_request();
    request.liquidation.collateral_share_receiver = Some(Principal::management_canister());

    let receipts = executor
        .process(&vec![request.clone(), request, icp_request()])
        .await
        .unwrap();

    assert!(matches!(receipts[0].status, ExecutionStatus::ShareProfileSetupError(_)));
    assert!(matches!(&receipts[1].status, ExecutionStatus::FailedLiquidation(_)));
    assert!(receipts[1].liquidation_result.is_none());
    assert!(matches!(receipts[2].status, ExecutionStatus::Success));
}

#[tokio::test]
async fn ownership_change_after_repayment_stops_only_shares_and_keeps_refund_result() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
        .withf(|_, _, arg| request_has_share_payout(arg))
        .times(1)
        .returning(|_, _, _| {
            let mut result = make_liquidation_result(42);
            result.status = LiquidationStatus::FailedLiquidation("arbitrary human wording".to_string());
            Ok(Ok(result))
        });
    agent
        .expect_call_query::<Option<candid::Principal>>()
        .times(1)
        .returning(|_, method, _| {
            assert_eq!(method, "get_wallet_profile");
            Ok(Some(Principal::self_authenticating(b"changed owner")))
        });
    accept_token_liquidations(&mut agent, 2);
    let mut intents = MockLiquidationIntentStore::new();
    intents.expect_create_submitting().times(3).returning(|_, _| Ok(()));
    intents.expect_mark_accepted().times(2).returning(|_, _, _| Ok(()));
    intents.expect_mark_failed().times(1).returning(|_, id, receipt, _| {
        assert_eq!(id.as_deref(), Some("42"));
        assert!(receipt.as_ref().unwrap().liquidation_result.is_some());
        Ok(())
    });
    let executor = test_executor(agent, intents);
    let mut request = icp_request();
    request.liquidation.collateral_share_receiver = Some(Principal::management_canister());
    let receipts = executor.process(&vec![request.clone()]).await.unwrap();
    assert!(matches!(
        receipts[0].status,
        ExecutionStatus::ShareProfileSetupError(ShareProfileError::OwnershipChanged { .. })
    ));
    assert_only_share_submissions_stop(&executor, request).await;
}

#[tokio::test]
async fn profile_rechecks_keep_local_failures_typed_and_preserve_refunds() {
    let expected = Principal::management_canister();
    let cases = [
        (Ok(None), Some(ShareProfileError::ProfileNotFound)),
        // A query without an answer is not a setup error, so it does not stop the submissions.
        (Err("query unavailable".to_string()), None),
        (Ok(Some(expected)), None),
    ];
    for (profile_result, expected_error) in cases {
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
            .times(1)
            .returning(|_, _, _| {
                let mut result = make_liquidation_result(42);
                result.status = LiquidationStatus::FailedLiquidation("any failure wording".to_string());
                Ok(Ok(result))
            });
        agent
            .expect_call_query::<Option<Principal>>()
            .times(1)
            .return_once(move |_, _, _| profile_result);
        let mut intents = MockLiquidationIntentStore::new();
        intents.expect_create_submitting().times(1).returning(|_, _| Ok(()));
        intents.expect_mark_failed().times(1).returning(|_, id, receipt, _| {
            assert_eq!(id.as_deref(), Some("42"));
            assert!(receipt.unwrap().liquidation_result.is_some());
            Ok(())
        });
        let executor = test_executor(agent, intents);
        let mut request = icp_request();
        request.liquidation.collateral_share_receiver = Some(expected);
        let receipts = executor.process(&vec![request]).await.unwrap();
        match expected_error {
            Some(expected_error) => {
                assert!(
                    matches!(&receipts[0].status, ExecutionStatus::ShareProfileSetupError(error) if error == &expected_error)
                );
                assert!(executor.share_submissions_stopped());
                assert!(executor.process(&vec![]).await.is_ok());
            }
            None => {
                assert!(matches!(&receipts[0].status, ExecutionStatus::FailedLiquidation(_)));
                assert!(executor.process(&vec![]).await.is_ok());
            }
        }
    }
}

/// A profile query without an answer makes only share requests wait. They go on after a check that passes.
#[tokio::test]
async fn a_profile_query_without_an_answer_holds_share_requests_and_not_token_requests() {
    let expected = Principal::management_canister();
    let mut agent = MockPipelineAgent::new();
    let updates = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen_updates = updates.clone();
    agent
        .expect_call_update::<Result<LiquidationResult, ProtocolError>>()
        .returning(move |_, _, _| {
            // The first call fails after repayment, which starts the profile check. Later calls are plain refusals.
            if seen_updates.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                let mut result = make_liquidation_result(42);
                result.status = LiquidationStatus::FailedLiquidation("any failure wording".to_string());
                Ok(Ok(result))
            } else {
                Ok(Err(ProtocolError::NoLiquidity))
            }
        });
    let queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen_queries = queries.clone();
    agent
        .expect_call_query::<Option<Principal>>()
        .returning(move |_, _, _| {
            // The first two checks get no answer, and the third one passes.
            match seen_queries.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 | 1 => Err("query unavailable".to_string()),
                _ => Ok(Some(expected)),
            }
        });
    let mut intents = MockLiquidationIntentStore::new();
    let intents_written = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen_intents = intents_written.clone();
    intents.expect_create_submitting().returning(move |_, _| {
        seen_intents.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    });
    intents.expect_mark_failed().returning(|_, _, _, _| Ok(()));
    let executor = test_executor(agent, intents);
    let token_request = icp_request();
    let mut share_request = icp_request();
    share_request.liquidation.collateral_share_receiver = Some(expected);

    executor.process(&vec![share_request.clone()]).await.unwrap();
    assert_eq!(updates.load(std::sync::atomic::Ordering::SeqCst), 1);

    // The check still gets no answer: the share request is not submitted, and the token request is.
    let receipts = executor
        .process(&vec![share_request.clone(), token_request])
        .await
        .unwrap();
    let ExecutionStatus::FailedLiquidation(not_submitted) = &receipts[0].status else {
        panic!("the share request must not be submitted: {:?}", receipts[0].status);
    };
    assert!(not_submitted.contains("could not be verified"), "{not_submitted}");
    assert_eq!(
        updates.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "only the token request ran"
    );
    assert_eq!(
        intents_written.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the share request that waits writes no intent"
    );

    // The check passes, so the share request is submitted again.
    executor.process(&vec![share_request]).await.unwrap();
    assert_eq!(updates.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(queries.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[test]
fn profile_errors_are_specific_to_share_requests() {
    assert_eq!(liquidation_profile_error(None, &ProtocolError::ProfileNotFound), None);
    assert_eq!(
        liquidation_profile_error(Some(Principal::management_canister()), &ProtocolError::NoLiquidity),
        None
    );
}
