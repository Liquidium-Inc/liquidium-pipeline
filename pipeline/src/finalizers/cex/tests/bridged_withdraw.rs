//! The return bridge after a MEXC withdrawal (ckETH and ckERC20).
use super::*;
use liquidium_pipeline_connectors::backend::bridge_backend::TransactionPayment;

/// A native ETH return at `WithdrawPending`, with the exchange's delivery
/// reported complete and `bridgeable` ETH in the wallet above the gas reserve.
/// `sends` is how many bridge sends the test allows.
async fn native_eth_return_at_the_wallet(
    bridgeable: f64,
    sends: usize,
) -> (CexVenueFinalizer<MockCexBackend>, CexState) {
    let mut cex = MockCexBackend::new();
    let mut bridge = MockBridgeBackend::new();
    let transfers = MockTransferActions::new();
    let liquidator = Principal::management_canister();

    cex.expect_withdraw()
        .times(1)
        .returning(|asset, network, address, amount, _withdraw_order_id| {
            assert_eq!(asset, "ETH");
            assert_eq!(network, "ETH");
            assert_eq!(address, "0x2222222222222222222222222222222222222222");
            assert!(amount > 0.0);
            Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
                asset: asset.to_string(),
                network: network.to_string(),
                amount,
                txid: Some("cex-native-eth-tx".to_string()),
                internal_id: Some("withdraw-native-eth".to_string()),
            })
        });

    cex.expect_get_withdraw_status_snapshot_by_id()
        .returning(|coin, withdraw_id| {
            assert_eq!(coin, "ETH");
            assert_eq!(withdraw_id, "withdraw-native-eth");
            Ok(WithdrawStatusSnapshot {
                status: WithdrawStatus::Completed,
                txid: Some("0xcompleted".to_string()),
                transaction_fee: Some(0.000043),
            })
        });

    bridge
        .expect_get_source_balance()
        .returning(move |asset, chain, address| {
            assert_eq!(asset, "ETH");
            assert_eq!(chain, "ETH");
            assert_eq!(address, "0x2222222222222222222222222222222222222222");
            // ETH source balance is reported after reserving gas for the bridge transaction.
            Ok(bridgeable)
        });
    // The reserve the wallet keeps for the helper deposit's gas.
    bridge.expect_get_source_fee_budget().returning(|_, _, _| Ok(0.005));

    bridge.expect_prepare_bridge_send().times(sends).returning(move |request| {
        assert_eq!(request.asset, "ETH");
        assert_eq!(request.source_chain, "ETH");
        assert_eq!(request.target_asset, "ckETH");
        assert_eq!(request.source_address, "0x2222222222222222222222222222222222222222");
        assert!((request.amount - (bridgeable - 1e-15)).abs() < 1e-18);
        Ok(evm_bridge_send())
    });
    bridge.expect_track_deposit().times(sends).returning(|_, _, _, _, _| {
        Ok(DepositNotice::Accepted(BridgeSubmission {
            bridge_id: "bridge-native-eth".to_string(),
        }))
    });
    bridge.expect_get_bridge_status().times(0);

    let finalizer = CexVenueFinalizer::new(
        Arc::new(cex),
        Arc::new(transfers),
        liquidator,
        TEST_MAX_SELL_SLIPPAGE_BPS,
        TEST_CEX_MIN_EXEC_USD,
        TEST_CEX_SLICE_TARGET_RATIO,
    )
    .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)).with_outbound(Arc::new(if sends == 0 {
        // A leg that waits sends nothing, so any send fails the test.
        liquidium_pipeline_core::outbound::MockOutboundSender::new()
    } else {
        landing_sender()
    })));

    let receipt = make_execution_receipt_with_assets(113, native_icp_token(), cketh_token());
    let mut state = finalizer
        .prepare("113", &receipt)
        .await
        .expect("prepare should succeed");
    assert!(state.withdraw.bridge.withdraw_bridge_required);
    state.step = CexStep::Withdraw;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        0.0200899299,
    ));

    finalizer.withdraw(&mut state).await.expect("the first cycle saves the withdrawal request");
    finalizer
        .withdraw(&mut state)
        .await
        .expect("withdraw submit should succeed");
    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert_eq!(state.withdraw.withdraw_id.as_deref(), Some("withdraw-native-eth"));
    assert!(state.withdraw.bridge.withdraw_bridge_id.is_none());

    (finalizer, state)
}

const WITHDRAW_TX: &str = "0x02757aa8ab1355493c1b2d84f60a1c7e93d5b8426f0e9a3d17c6b24f58a0de13";

/// A ckBTC -> ckUSDC leg whose 1.5 USDC withdrawal the exchange reports as sent in `WITHDRAW_TX`.
/// `bridge` answers the chain reads of the return bridge.
async fn sent_withdrawal(bridge: MockBridgeBackend) -> (CexVenueFinalizer<MockCexBackend>, CexState) {
    let mut cex = MockCexBackend::new();
    cex.expect_get_withdraw_status_snapshot_by_id().returning(|_, _| {
        Ok(WithdrawStatusSnapshot {
            status: WithdrawStatus::Completed,
            txid: Some(WITHDRAW_TX.to_string()),
            transaction_fee: Some(0.1),
        })
    });
    let finalizer = CexVenueFinalizer::new(
        Arc::new(cex),
        Arc::new(MockTransferActions::new()),
        Principal::management_canister(),
        TEST_MAX_SELL_SLIPPAGE_BPS,
        TEST_CEX_MIN_EXEC_USD,
        TEST_CEX_SLICE_TARGET_RATIO,
    )
    .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)));
    let receipt = make_execution_receipt_with_assets(111, ckbtc_token(), ckusdc_token());
    let mut state = finalizer.prepare("111", &receipt).await.expect("prepare should succeed");
    state.step = CexStep::WithdrawPending;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        1.5,
    ));
    state.withdraw.withdraw_id = Some("withdraw-1".to_string());
    state.withdraw.withdraw_txid = Some(WITHDRAW_TX.to_string());
    state.withdraw.withdraw_accepted_at_ts = Some(crate::utils::now_ts());
    (finalizer, state)
}

/// A bridge that answers the read of `WITHDRAW_TX`: 1.4 USDC is the withdrawal after the exchange fee.
fn bridge_reading(payment: TransactionPayment) -> MockBridgeBackend {
    let mut bridge = MockBridgeBackend::new();
    bridge
        .expect_payment_in_transaction()
        .times(1)
        .returning(move |asset, chain, wallet, transaction| {
            assert_eq!((asset, chain), ("USDC", "ETH"));
            assert_eq!(wallet, "0x2222222222222222222222222222222222222222");
            assert_eq!(transaction, WITHDRAW_TX);
            Ok(payment)
        });
    bridge
}

#[tokio::test]
async fn mexc_withdraw_bridge_waits_when_source_balance_below_expected_net() {
    let mut cex = MockCexBackend::new();
    let mut bridge = MockBridgeBackend::new();
    let transfers = MockTransferActions::new();
    let liquidator = Principal::management_canister();

    cex.expect_withdraw()
        .times(1)
        .returning(|asset, network, address, amount, _withdraw_order_id| {
            assert_eq!(asset, "USDC");
            assert_eq!(network, "ETH");
            assert_eq!(address, "0x2222222222222222222222222222222222222222");
            assert!((amount - 1.5).abs() < 1e-12);
            Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
                asset: asset.to_string(),
                network: network.to_string(),
                amount,
                txid: Some("cex-tx-fee".to_string()),
                internal_id: Some("withdraw-fee".to_string()),
            })
        });

    cex.expect_get_withdraw_status_snapshot_by_id()
        .times(1)
        .returning(|coin, withdraw_id| {
            assert_eq!(coin, "USDC");
            assert_eq!(withdraw_id, "withdraw-fee");
            Ok(WithdrawStatusSnapshot {
                status: WithdrawStatus::Completed,
                txid: Some("0xcompleted".to_string()),
                transaction_fee: None,
            })
        });

    bridge
        .expect_get_source_balance()
        .times(1)
        .returning(|asset, chain, address| {
            assert_eq!(asset, "USDC");
            assert_eq!(chain, "ETH");
            assert_eq!(address, "0x2222222222222222222222222222222222222222");
            // Simulate a stale/dust bridge source balance before the expected withdrawal credit arrives.
            Ok(1.4)
        });

    bridge.expect_submit_bridge().times(0);
    bridge.expect_get_bridge_status().times(0);

    let finalizer = CexVenueFinalizer::new(
        Arc::new(cex),
        Arc::new(transfers),
        liquidator,
        TEST_MAX_SELL_SLIPPAGE_BPS,
        TEST_CEX_MIN_EXEC_USD,
        TEST_CEX_SLICE_TARGET_RATIO,
    )
    .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)));

    let receipt = make_execution_receipt_with_assets(111, ckbtc_token(), ckusdc_token());
    let mut state = finalizer
        .prepare("111", &receipt)
        .await
        .expect("prepare should succeed");
    assert!(state.withdraw.bridge.withdraw_bridge_required);
    state.step = CexStep::Withdraw;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        1.5,
    ));

    finalizer.withdraw(&mut state).await.expect("the first cycle saves the withdrawal request");
    finalizer
        .withdraw(&mut state)
        .await
        .expect("withdraw submit should succeed");
    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert_eq!(state.withdraw.withdraw_id.as_deref(), Some("withdraw-fee"));
    assert!(state.withdraw.bridge.withdraw_bridge_id.is_none());

    finalizer
        .withdraw(&mut state)
        .await
        .expect("bridge submit should wait for expected source balance");
    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert!(state.withdraw.bridge.withdraw_bridge_id.is_none());
}

/// Review finding 8 on the bridged path: a canceled exchange withdrawal is
/// requested again before any bridge step runs.
#[tokio::test]
async fn a_canceled_withdrawal_before_the_return_bridge_is_requested_again() {
    let mut cex = MockCexBackend::new();
    let mut bridge = MockBridgeBackend::new();
    cex.expect_withdraw()
        .times(1)
        .returning(|asset, network, _, amount, _withdraw_order_id| {
            Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
                asset: asset.to_string(),
                network: network.to_string(),
                amount,
                txid: None,
                internal_id: Some("canceled-withdraw".to_string()),
            })
        });
    cex.expect_get_withdraw_status_snapshot_by_id()
        .times(1)
        .returning(|_, _| {
            Ok(WithdrawStatusSnapshot {
                status: WithdrawStatus::Canceled,
                txid: None,
                transaction_fee: None,
            })
        });
    bridge.expect_get_source_balance().times(0);
    bridge.expect_submit_bridge().times(0);
    let finalizer = CexVenueFinalizer::new(
        Arc::new(cex),
        Arc::new(MockTransferActions::new()),
        Principal::management_canister(),
        TEST_MAX_SELL_SLIPPAGE_BPS,
        TEST_CEX_MIN_EXEC_USD,
        TEST_CEX_SLICE_TARGET_RATIO,
    )
    .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)));
    let receipt = make_execution_receipt_with_assets(112, ckbtc_token(), ckusdc_token());
    let mut state = finalizer.prepare("112", &receipt).await.unwrap();
    state.step = CexStep::Withdraw;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        1.5,
    ));

    finalizer.withdraw(&mut state).await.expect("the request is saved");
    finalizer.withdraw(&mut state).await.expect("the request is sent");
    finalizer
        .withdraw(&mut state)
        .await
        .expect("the cancel reopens the withdrawal");

    assert!(matches!(state.step, CexStep::Withdraw));
    assert!(state.withdraw.withdraw_id.is_none());
    assert_eq!(state.withdraw.withdraw_attempt, 1);
    assert_eq!(state.withdraw.withdraw_failures, 1);
}

#[tokio::test]
async fn mexc_withdraw_bridge_deferral_keeps_step_pending_then_submits() {
    let mut cex = MockCexBackend::new();
    let mut bridge = MockBridgeBackend::new();
    let liquidator = Principal::management_canister();

    cex.expect_withdraw().times(1).returning(|asset, network, _address, amount, _withdraw_order_id| {
        Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
            asset: asset.to_string(),
            network: network.to_string(),
            amount,
            txid: Some("cex-tx-deferred".to_string()),
            internal_id: Some("withdraw-deferred".to_string()),
        })
    });
    cex.expect_get_withdraw_status_snapshot_by_id().times(2).returning(|_, _| {
        Ok(WithdrawStatusSnapshot {
            status: WithdrawStatus::Completed,
            txid: Some("0xcompleted".to_string()),
            transaction_fee: None,
        })
    });
    bridge.expect_get_source_balance().times(2).returning(|_, _, _| Ok(1.5));
    let calls = Arc::new(std::sync::Mutex::new(0u32));
    let submit_calls = calls.clone();
    bridge.expect_prepare_bridge_send().times(2).returning(move |_| {
        let mut calls = submit_calls.lock().unwrap();
        *calls += 1;
        if *calls == 1 {
            Err(BridgeError::Deferred("bridge wallet has pending transactions".into()))
        } else {
            Ok(evm_bridge_send())
        }
    });
    bridge.expect_track_deposit().times(1).returning(|_, _, _, _, _| {
        Ok(DepositNotice::Accepted(BridgeSubmission {
            bridge_id: "bridge-after-wait".to_string(),
        }))
    });

    let finalizer = CexVenueFinalizer::new(
        Arc::new(cex),
        Arc::new(MockTransferActions::new()),
        liquidator,
        TEST_MAX_SELL_SLIPPAGE_BPS,
        TEST_CEX_MIN_EXEC_USD,
        TEST_CEX_SLICE_TARGET_RATIO,
    )
    .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)).with_outbound(Arc::new(landing_sender())));

    let receipt = make_execution_receipt_with_assets(112, ckbtc_token(), ckusdc_token());
    let mut state = finalizer.prepare("112", &receipt).await.expect("prepare should succeed");
    state.step = CexStep::Withdraw;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        1.5,
    ));

    finalizer.withdraw(&mut state).await.expect("the first cycle saves the withdrawal request");
    finalizer.withdraw(&mut state).await.expect("cex withdraw submit");
    finalizer
        .withdraw(&mut state)
        .await
        .expect("a deferred bridge submission is a wait, not an error");
    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert!(state.withdraw.bridge.withdraw_bridge_id.is_none());

    finalizer.withdraw(&mut state).await.expect("bridge submits once the wallet is idle");
    finalizer.withdraw(&mut state).await.expect("the saved bridge send goes out");
    finalizer.withdraw(&mut state).await.expect("the landed send is tracked");
    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert_eq!(
        state.withdraw.bridge.withdraw_bridge_id.as_deref(),
        Some("bridge-after-wait")
    );
}

/// Review findings 12 and 13: a held exchange withdrawal and a busy bridge
/// wallet each waited forever with no alert.
#[tokio::test]
async fn every_wait_before_the_return_bridge_ends_at_the_delivery_bound() {
    for held_by_exchange in [true, false] {
        let mut cex = MockCexBackend::new();
        let mut bridge = MockBridgeBackend::new();
        cex.expect_withdraw()
            .times(1)
            .returning(|asset, network, _, amount, _| {
                Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
                    asset: asset.to_string(),
                    network: network.to_string(),
                    amount,
                    txid: None,
                    internal_id: Some("held-withdraw".to_string()),
                })
            });
        cex.expect_get_withdraw_status_snapshot_by_id().returning(move |_, _| {
            Ok(WithdrawStatusSnapshot {
                status: if held_by_exchange {
                    WithdrawStatus::Pending
                } else {
                    WithdrawStatus::Completed
                },
                txid: (!held_by_exchange).then(|| "0xcompleted".to_string()),
                transaction_fee: None,
            })
        });
        bridge.expect_get_source_balance().returning(|_, _, _| Ok(1.5));
        bridge
            .expect_prepare_bridge_send()
            .returning(|_| Err(BridgeError::Deferred("bridge wallet has pending transactions".into())));
        let finalizer = CexVenueFinalizer::new(
            Arc::new(cex),
            Arc::new(MockTransferActions::new()),
            Principal::management_canister(),
            TEST_MAX_SELL_SLIPPAGE_BPS,
            TEST_CEX_MIN_EXEC_USD,
            TEST_CEX_SLICE_TARGET_RATIO,
        )
        .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)));
        let receipt = make_execution_receipt_with_assets(113, ckbtc_token(), ckusdc_token());
        let mut state = finalizer.prepare("113", &receipt).await.unwrap();
        state.step = CexStep::Withdraw;
        state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
            state.withdraw.withdraw_asset.clone(),
            1.5,
        ));

        finalizer.withdraw(&mut state).await.expect("the request is saved");
        finalizer.withdraw(&mut state).await.expect("the request is sent");
        finalizer
            .withdraw(&mut state)
            .await
            .expect("within the bound the leg waits");
        assert!(matches!(state.step, CexStep::WithdrawPending));

        let accepted_at = state.withdraw.withdraw_accepted_at_ts.expect("the wait has a clock");
        state.withdraw.withdraw_accepted_at_ts = Some(accepted_at - 2 * 60 * 60);
        let error = finalizer.withdraw(&mut state).await.unwrap_err();
        assert!(error.to_string().contains("still waits"), "{error}");
        assert!(matches!(state.step, CexStep::WithdrawPending));
    }
}

#[tokio::test]
async fn mexc_deposit_bridge_deferral_keeps_step_pending_then_submits() {
    let mut cex = MockCexBackend::new();
    cex.expect_check_funding_route().returning(|_| Ok(()));
    let mut bridge = MockBridgeBackend::new();
    let mut transfers = MockTransferActions::new();

    cex.expect_get_balance().returning(|_| Ok(10.0));
    cex.expect_get_deposit_address().returning(|_, _| {
        Ok(DepositAddress {
            asset: "USDC".to_string(),
            network: "ETH".to_string(),
            address: "0x1111111111111111111111111111111111111111".to_string(),
            tag: None,
        })
    });
    transfers
        .expect_transfer()
        .times(1)
        .returning(|_token, _to, _amount| Ok("tx-bridge-deferred".to_string()));
    bridge.expect_get_source_balance().returning(|_, _, _| Ok(10.0));
    bridge.expect_get_fee_budget().returning(|_, _, _| {
        Ok(BridgeFeeBudget {
            source_fee_budget: 0.0,
            destination_fee_budget: 0.0,
            provider_fee_budget_native_units: None,
            ..BridgeFeeBudget::default()
        })
    });
    bridge.expect_get_minimum_bridge_amount().returning(|_, _, _| Ok(0.0));
    bridge.expect_prepare_submission().times(2).returning(|_| Ok(Some(1)));
    let calls = Arc::new(std::sync::Mutex::new(0u32));
    let submit_calls = calls.clone();
    bridge.expect_submit_bridge().times(2).returning(move |_| {
        let mut calls = submit_calls.lock().unwrap();
        *calls += 1;
        if *calls == 1 {
            Err(BridgeError::Deferred("bridge wallet has pending transactions".into()))
        } else {
            Ok(BridgeSubmission {
                bridge_id: "bridge-after-wait".to_string(),
            })
        }
    });

    let finalizer =
        test_finalizer(Arc::new(cex), Arc::new(transfers)).with_bridge_runtime(bridge_dependencies(Arc::new(bridge)));

    let receipt = make_execution_receipt_with_assets(82, ckusdc_token(), ckbtc_token());
    let mut state = finalizer.prepare("82", &receipt).await.expect("prepare should succeed");
    assert!(state.deposit.bridge.deposit_bridge_required);

    fund(&finalizer, &mut state).await;
    finalizer.deposit(&mut state).await.expect("transfer and record the attempt");
    finalizer
        .deposit(&mut state)
        .await
        .expect("a deferred bridge submission is a wait, not an error");
    assert!(matches!(state.step, CexStep::DepositPending));
    assert_eq!(state.deposit.deposit_txid.as_deref(), Some("tx-bridge-deferred"));
    assert!(state.deposit.bridge.deposit_bridge_id.is_none());
    // The backend proved nothing was sent, so the call is dropped.
    assert!(state.deposit.bridge.deposit_bridge_call.is_none());

    finalizer.deposit(&mut state).await.expect("a new call is saved");
    finalizer.deposit(&mut state).await.expect("bridge submits once the wallet is idle");
    assert_eq!(
        state.deposit.bridge.deposit_bridge_id.as_deref(),
        Some("bridge-after-wait")
    );
}

#[tokio::test]
async fn mexc_native_eth_withdraw_bridge_uses_bridgeable_balance_after_gas_reserve() {
    let (finalizer, mut state) = native_eth_return_at_the_wallet(0.016425721728152685, 1).await;

    finalizer
        .withdraw(&mut state)
        .await
        .expect("bridge submit should use bridgeable source balance");
    finalizer.withdraw(&mut state).await.expect("the saved bridge send goes out");
    finalizer.withdraw(&mut state).await.expect("the landed send is tracked");
    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert_eq!(
        state.withdraw.bridge.withdraw_bridge_id.as_deref(),
        Some("bridge-native-eth")
    );
}

/// The wallet's spare ETH is not the delivery. A gap above the gas reserve
/// means the delivery has not landed, so the leg waits and sends nothing.
#[tokio::test]
async fn a_native_eth_return_waits_while_the_wallet_holds_only_other_eth() {
    let (finalizer, mut state) = native_eth_return_at_the_wallet(0.0049, 0).await;

    finalizer
        .withdraw(&mut state)
        .await
        .expect("the leg waits for its delivery");

    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert!(state.withdraw.bridge.withdraw_bridge_funding.is_none(), "no send is saved");
    assert!(state.withdraw.bridge.withdraw_bridge_id.is_none());
}

#[tokio::test]
async fn mexc_direct_withdraw_waits_for_the_fee_after_an_immediate_txid() {
    let mut cex = MockCexBackend::new();
    let transfers = MockTransferActions::new();

    cex.expect_withdraw()
        .times(1)
        .returning(|asset, network, address, amount, _withdraw_order_id| {
            assert_eq!(asset, "ckUSDT");
            assert_eq!(network, "ICP");
            assert_eq!(address, &Principal::anonymous().to_text());
            assert!(amount > 0.0);
            Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
                asset: asset.to_string(),
                network: network.to_string(),
                amount,
                txid: Some("tx-direct".to_string()),
                internal_id: Some("withdraw-direct".to_string()),
            })
        });
    confirm_saved_withdrawal(&mut cex, "withdraw-direct");

    let finalizer = test_finalizer(Arc::new(cex), Arc::new(transfers));

    let receipt = make_execution_receipt(13);
    let mut state = finalizer.prepare("13", &receipt).await.expect("prepare should succeed");
    state.step = CexStep::Withdraw;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        1.0,
    ));

    finalizer.withdraw(&mut state).await.expect("the first cycle saves the withdrawal request");
    finalizer
        .withdraw(&mut state)
        .await
        .expect("saves the immediate transaction ID");
    assert_eq!(state.step, CexStep::WithdrawPending);
    assert_eq!(state.withdraw.withdraw_txid.as_deref(), Some("tx-direct"));
    finalizer.withdraw(&mut state).await.expect("confirms the fee");
    assert_eq!(state.withdraw.size_out.as_ref().unwrap().to_f64(), 0.99);
    assert!(matches!(state.step, CexStep::Completed));
    assert_eq!(state.withdraw.withdraw_id.as_deref(), Some("withdraw-direct"));
}

#[tokio::test]
async fn mexc_non_bridge_withdraw_keeps_evm_destination_address() {
    let mut cex = MockCexBackend::new();
    let transfers = MockTransferActions::new();
    let expected_address = "0x1111111111111111111111111111111111111111".to_string();

    cex.expect_withdraw()
        .times(1)
        .returning(move |asset, network, address, amount, _withdraw_order_id| {
            assert_eq!(asset, "USDC");
            assert_eq!(network, "evm-eth");
            assert_eq!(address, expected_address);
            assert!(amount > 0.0);
            Ok(liquidium_pipeline_connectors::backend::cex_backend::WithdrawalReceipt {
                asset: asset.to_string(),
                network: network.to_string(),
                amount,
                txid: Some("tx-evm-direct".to_string()),
                internal_id: Some("withdraw-evm-direct".to_string()),
            })
        });
    confirm_saved_withdrawal(&mut cex, "withdraw-evm-direct");

    let finalizer = test_finalizer(Arc::new(cex), Arc::new(transfers));

    let debt_token = ChainToken::EvmErc20 {
        chain: "eth".to_string(),
        token_address: "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48".to_string(),
        symbol: "USDC".to_string(),
        decimals: 6,
        fee: Nat::from(0u8),
    };
    let receipt = make_execution_receipt_with_assets(14, ckbtc_token(), debt_token);
    let mut state = finalizer.prepare("14", &receipt).await.expect("prepare should succeed");
    state.step = CexStep::Withdraw;
    state.withdraw.withdraw_address = "0x1111111111111111111111111111111111111111".to_string();
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        1.0,
    ));

    finalizer.withdraw(&mut state).await.expect("the first cycle saves the withdrawal request");
    finalizer
        .withdraw(&mut state)
        .await
        .expect("saves the immediate transaction ID");
    assert_eq!(state.step, CexStep::WithdrawPending);
    assert_eq!(state.withdraw.withdraw_txid.as_deref(), Some("tx-evm-direct"));
    finalizer.withdraw(&mut state).await.expect("confirms the fee");
    assert_eq!(state.withdraw.size_out.as_ref().unwrap().to_f64(), 0.99);
    assert!(matches!(state.step, CexStep::Completed));
    assert_eq!(state.withdraw.withdraw_id.as_deref(), Some("withdraw-evm-direct"));
}

/// The bridge wallet is shared: funds of another row there must not start this row's bridge.
#[tokio::test]
async fn a_withdrawal_that_the_chain_does_not_show_waits_and_reads_no_wallet_balance() {
    // No balance expectation: a read of the shared wallet would fail the test.
    let (finalizer, mut state) = sent_withdrawal(bridge_reading(TransactionPayment::NotOnChain)).await;

    finalizer.withdraw(&mut state).await.expect("the leg waits");

    assert!(matches!(state.step, CexStep::WithdrawPending));
    assert!(state.withdraw.bridge.awaits_funds());
}

/// A short payment waits and never reads the shared wallet: the exchange can report its fee late.
#[tokio::test]
async fn a_withdrawal_that_paid_less_than_reported_waits_then_errors_at_the_bound() {
    for (accepted_secs_ago, errors) in [(60, false), (WITHDRAW_DELIVERY_TIMEOUT_SECS + 60, true)] {
        // No balance expectation: a read of the shared wallet would fail the test.
        let (finalizer, mut state) = sent_withdrawal(bridge_reading(TransactionPayment::Paid(1.2))).await;
        state.withdraw.withdraw_accepted_at_ts = Some(crate::utils::now_ts() - accepted_secs_ago);

        let outcome = finalizer.withdraw(&mut state).await;

        assert_eq!(outcome.is_err(), errors, "{outcome:?}");
        if let Err(error) = outcome {
            let text = error.to_string();
            assert!(text.contains("1.4") && text.contains("paid 1.2"), "{text}");
        }
        assert!(matches!(state.step, CexStep::WithdrawPending));
        assert!(state.withdraw.bridge.awaits_funds());
    }
}

#[tokio::test]
async fn a_withdrawal_that_the_chain_shows_lets_the_bridge_read_the_wallet() {
    let mut bridge = bridge_reading(TransactionPayment::Paid(1.4));
    // The wallet is short, so the leg waits after the read. The read is what the test checks.
    bridge.expect_get_source_balance().times(1).returning(|_, _, _| Ok(0.0));
    let (finalizer, mut state) = sent_withdrawal(bridge).await;

    finalizer.withdraw(&mut state).await.expect("the leg waits for the balance");

    assert!(matches!(state.step, CexStep::WithdrawPending));
}

/// An exchange that names no chain transaction keeps the balance check alone.
#[tokio::test]
async fn a_withdrawal_without_a_chain_transaction_keeps_the_balance_check() {
    let mut bridge = MockBridgeBackend::new();
    bridge.expect_payment_in_transaction().times(0);
    bridge.expect_get_source_balance().times(1).returning(|_, _, _| Ok(0.0));
    let (finalizer, mut state) = sent_withdrawal(bridge).await;
    state.withdraw.withdraw_txid = Some("internal-id-17".to_string());

    finalizer.withdraw(&mut state).await.expect("the leg waits for the balance");

    assert!(matches!(state.step, CexStep::WithdrawPending));
}
