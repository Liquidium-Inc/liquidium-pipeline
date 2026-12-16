use candid::Encode;
use ic_agent::{Agent, identity::BasicIdentity};
use liquidium_pipeline_core::types::{
    lending_bindings::SignedRequest2,
    protocol_types::{IcpCallerAuth, LendingSignature},
};

use super::super::supply_authorization::{SupplyAuthorizationError, prepare_supply_authorization};
use super::*;
use crate::liquidation::funding_policy::FundingConfig;
use crate::utils::now_ts;

pub(super) fn funding_profile() -> Principal {
    Principal::self_authenticating(b"funding profile")
}

pub(super) fn supply_request() -> ExecutorRequest {
    let mut request = icp_request();
    request.funding = SelectedFunding::Supply {
        profile: funding_profile(),
    };
    request
}

pub(super) fn mock_signer(authenticated: bool, reads: usize) -> (MockPipelineAgent, Principal) {
    let builder = Agent::builder().with_url("http://127.0.0.1:4943");
    let signer = if authenticated {
        builder
            .with_identity(BasicIdentity::from_raw_key(&[7; 32]))
            .build()
            .unwrap()
    } else {
        builder.build().unwrap()
    };
    let caller = signer.get_principal().unwrap();
    let mut agent = MockPipelineAgent::new();
    agent.expect_agent().times(reads).returning(move || signer.clone());
    (agent, caller)
}

pub(super) fn expect_pause(agent: &mut MockPipelineAgent, paused: bool) {
    agent
        .expect_call_query::<bool>()
        .once()
        .returning(move |canister, method, args| {
            assert_eq!((*canister, method), (lending_canister(), "get_emergency_pause"));
            assert_eq!(args, Encode!().unwrap());
            Ok(paused)
        });
}

fn expect_liquidators(agent: &mut MockPipelineAgent, allowed: Principal) {
    agent
        .expect_call_query::<Vec<Principal>>()
        .once()
        .returning(move |canister, method, args| {
            assert_eq!((*canister, method), (lending_canister(), "get_liquidators"));
            assert_eq!(args, Encode!().unwrap());
            Ok(vec![allowed])
        });
}

pub(super) fn expect_link(agent: &mut MockPipelineAgent, caller: Principal, linked: Option<Principal>) {
    agent
        .expect_call_query::<Option<Principal>>()
        .once()
        .returning(move |canister, method, args| {
            assert_eq!((*canister, method), (lending_canister(), "get_wallet_profile"));
            assert_eq!(Decode!(&args, String).unwrap(), Account::from(caller).to_string());
            Ok(linked)
        });
}

#[tokio::test]
async fn prepares_exact_terms_for_both_payouts_with_the_agent_caller() {
    for (paused, shares, ttl) in [(false, false, 1), (true, true, 300)] {
        let (mut agent, caller) = mock_signer(true, 1);
        assert_ne!(caller, funding_profile());
        expect_pause(&mut agent, paused);
        if paused {
            expect_liquidators(&mut agent, caller);
        }
        expect_link(&mut agent, caller, Some(funding_profile()));
        let config = FundingConfig::parse(None, None, None, Some(&ttl.to_string())).unwrap();
        let mut request = supply_request();
        request.liquidation.collateral_share_receiver = shares.then(funding_profile);

        let before = now_ts() as u64;
        let authorization = prepare_supply_authorization(&agent, &lending_canister(), &request, &config)
            .await
            .unwrap();
        let after = now_ts() as u64;

        assert_eq!(authorization.data.funding_profile, funding_profile());
        assert_eq!(authorization.data.liquidation, request.liquidation);
        assert_eq!(authorization.data.min_collateral_amount, request.min_collateral_amount);
        assert!((before + ttl..=after + ttl).contains(&authorization.data.expiry_timestamp));
        assert_eq!(
            authorization.signature_info,
            LendingSignature::IcpCaller(IcpCallerAuth {
                principal: caller,
                subaccount: None
            })
        );
        let encoded = Encode!(&authorization.data.funding_profile, &authorization).unwrap();
        let (profile, wire) = Decode!(&encoded, Principal, SignedRequest2).unwrap();
        assert_eq!(profile, wire.data.funding_profile);
    }
}

#[tokio::test]
async fn a_paused_canister_requires_the_submitting_caller_on_the_list() {
    let (mut agent, caller) = mock_signer(true, 1);
    expect_pause(&mut agent, true);
    expect_liquidators(&mut agent, funding_profile());
    let config = FundingConfig::parse(None, None, None, None).unwrap();
    let result = prepare_supply_authorization(&agent, &lending_canister(), &supply_request(), &config).await;
    assert_eq!(result, Err(SupplyAuthorizationError::CallerPaused(caller)));
}

#[tokio::test]
async fn unavailable_pause_permissions_prevent_authorization() {
    let config = FundingConfig::parse(None, None, None, None).unwrap();
    for paused in [false, true] {
        let (mut agent, _) = mock_signer(true, 1);
        if paused {
            expect_pause(&mut agent, true);
            agent
                .expect_call_query::<Vec<Principal>>()
                .once()
                .returning(|_, _, _| Err("allowlist unavailable".into()));
        } else {
            agent
                .expect_call_query::<bool>()
                .once()
                .returning(|_, _, _| Err("pause status unavailable".into()));
        }
        let result = prepare_supply_authorization(&agent, &lending_canister(), &supply_request(), &config).await;
        assert!(matches!(result, Err(SupplyAuthorizationError::PauseCheck(_))));
    }
}

#[tokio::test]
async fn a_missing_or_changed_profile_prevents_authorization() {
    let other = Principal::self_authenticating(b"other profile");
    let config = FundingConfig::parse(None, None, None, None).unwrap();
    for (linked, expected) in [
        (None, ShareProfileError::ProfileNotFound),
        (
            Some(other),
            ShareProfileError::OwnershipChanged {
                expected: funding_profile(),
                actual: other,
            },
        ),
    ] {
        let (mut agent, caller) = mock_signer(true, 1);
        expect_pause(&mut agent, false);
        expect_link(&mut agent, caller, linked);
        let result = prepare_supply_authorization(&agent, &lending_canister(), &supply_request(), &config).await;
        assert_eq!(result, Err(SupplyAuthorizationError::LinkedProfile(expected)));
    }
}

#[tokio::test]
async fn rejects_anonymous_callers_without_queries() {
    let (agent, _) = mock_signer(false, 1);
    let config = FundingConfig::parse(None, None, None, None).unwrap();
    let result = prepare_supply_authorization(&agent, &lending_canister(), &supply_request(), &config).await;
    assert_eq!(result, Err(SupplyAuthorizationError::AnonymousCaller));
}

#[tokio::test]
async fn invalid_terms_are_rejected_before_accessing_the_agent() {
    let profile = funding_profile();
    let other = Principal::self_authenticating(b"other profile");
    let mut wrong_receiver = supply_request();
    wrong_receiver.liquidation.collateral_share_receiver = Some(other);
    let mut self_liquidation = supply_request();
    self_liquidation.liquidation.borrower = profile;
    let mut zero = supply_request();
    zero.liquidation.debt_amount = Nat::from(0u8);
    let default = FundingConfig::parse(None, None, None, None).unwrap();
    let pinned = FundingConfig::parse(None, Some(&other.to_text()), None, None).unwrap();
    for (request, config, expected) in [
        (icp_request(), &default, SupplyAuthorizationError::WalletFunding),
        (
            wrong_receiver,
            &default,
            SupplyAuthorizationError::ShareReceiverMismatch {
                receiver: other,
                profile,
            },
        ),
        (self_liquidation, &default, SupplyAuthorizationError::SelfLiquidation),
        (zero, &default, SupplyAuthorizationError::ZeroRepayment),
        (
            supply_request(),
            &pinned,
            SupplyAuthorizationError::ProfilePinMismatch {
                selected: profile,
                expected: other,
            },
        ),
    ] {
        let result =
            prepare_supply_authorization(&MockPipelineAgent::new(), &lending_canister(), &request, config).await;
        assert_eq!(result, Err(expected));
    }
}
