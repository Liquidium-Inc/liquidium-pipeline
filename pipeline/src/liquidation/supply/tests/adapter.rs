use super::*;
use candid::{Decode, Encode};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
use liquidium_pipeline_core::types::protocol_types::{LendingInflowSubaccount, LendingPoolError, LendingSupplyPool};

#[tokio::test]
async fn deposit_funding_requires_replicated_ownership_registration_and_destination() {
    use crate::liquidation::supply_adapter::verify_deposit;
    use icrc_ledger_types::icrc1::account::Account;

    let owner = Principal::from_slice(&[1]);
    let lending = Principal::from_slice(&[2]);
    let profile = Principal::from_slice(&[3]);
    let ledger = Principal::from_slice(&[4]);
    for (linked, registered, frozen, address) in [
        (None, ledger, false, None),
        (Some(profile), owner, false, None),
        (Some(profile), ledger, true, None),
        (Some(profile), ledger, false, Some(31)),
        (Some(profile), ledger, false, Some(32)),
    ] {
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_update::<Option<Principal>>()
            .once()
            .return_once(move |target, method, args| {
                assert_eq!((*target, method), (lending, "get_wallet_profile"));
                assert_eq!(Decode!(&args, String).unwrap(), Account::from(owner).to_string());
                Ok(linked)
            });
        agent
            .expect_call_update::<Vec<LendingSupplyPool>>()
            .once()
            .return_once(move |target, method, _| {
                assert_eq!((*target, method), (lending, "list_pools"));
                Ok(vec![LendingSupplyPool {
                    principal: pool(),
                    asset_type: AssetType::CkAsset(registered),
                    frozen,
                }])
            });
        if let Some(len) = address {
            agent
                .expect_call_update::<Vec<u8>>()
                .once()
                .return_once(move |target, method, args| {
                    assert_eq!((*target, method), (pool(), "get_inflow_subaccount"));
                    assert_eq!(args, Encode!(&LendingInflowSubaccount::Deposit(profile)).unwrap());
                    Ok(vec![9; len])
                });
        }
        agent.expect_call_signed_update().never();
        let verified = verify_deposit(&agent, lending, owner, profile, pool(), ledger).await;
        if address == Some(32) {
            let account = verified.unwrap().unwrap().account();
            assert_eq!(account.owner, pool());
            assert_eq!(account.subaccount, Some([9; 32]));
        } else {
            assert!(!matches!(verified, Ok(Some(_))));
        }
    }
}

#[tokio::test]
async fn deposit_credit_checks_decode_the_pool_error_and_never_send_a_transfer() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Result<(), LendingPoolError>>()
        .times(1)
        .returning(|_, method, arg| {
            assert_eq!(method, "check_subaccount");
            assert_eq!(Decode!(&arg, Vec<u8>).unwrap(), vec![3; 32]);
            Ok(Err(LendingPoolError::AmountBelowLedgerFee {
                ledger_fee: Nat::from(10u8),
            }))
        });
    assert!(
        crate::liquidation::supply_adapter::check_deposit(&agent, pool(), &[3; 32])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn registered_pools_are_discovered_without_registering_a_profile() {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Vec<LendingSupplyPool>>()
        .times(1)
        .returning(|_, method, args| {
            assert_eq!(method, "list_pools");
            assert_eq!(args, Encode!().unwrap());
            Ok(vec![LendingSupplyPool {
                principal: pool(),
                asset_type: AssetType::CkAsset(Principal::from_slice(&[7])),
                frozen: false,
            }])
        });
    let pools = crate::liquidation::supply_adapter::list_supply_pools(&agent, pool())
        .await
        .unwrap();
    assert_eq!(pools[0].principal, pool());
}

#[tokio::test]
async fn deposit_addresses_use_the_selected_pool_and_profile() {
    let profile = Principal::from_slice(&[11]);
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Vec<u8>>()
        .times(1)
        .returning(move |canister, method, args| {
            assert_eq!(canister, &pool());
            assert_eq!(method, "get_inflow_subaccount");
            assert_eq!(
                args,
                Encode!(&LendingInflowSubaccount::Deposit(profile))
                    .unwrap()
            );
            Ok(vec![9; 32])
        });
    let subaccount = crate::liquidation::supply_adapter::deposit_subaccount(&agent, profile, pool())
        .await
        .unwrap();
    assert_eq!(subaccount, [9; 32]);
}

#[tokio::test]
async fn malformed_deposit_addresses_are_rejected() {
    for length in [0, 31, 33] {
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_query::<Vec<u8>>()
            .times(1)
            .returning(move |_, _, _| Ok(vec![9; length]));
        assert!(
            crate::liquidation::supply_adapter::deposit_subaccount(&agent, Principal::anonymous(), pool())
                .await
                .is_err()
        );
    }
}
