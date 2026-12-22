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

/// Anvil's first development key, used only to build a local alloy wallet provider.
const LYING_RPC_SIGNER_KEY: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

struct LyingRpcState {
    relayed_raws: Vec<String>,
    pending_nonce: u64,
    finalized_nonce: u64,
    mined: bool,
    tx_hash: String,
    from: String,
}

struct LyingRpcServer {
    url: String,
    state: Arc<std::sync::Mutex<LyingRpcState>>,
    handle: tokio::task::JoinHandle<()>,
}

impl Drop for LyingRpcServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn read_rpc_http_body(stream: &mut tokio::net::TcpStream) -> Option<Vec<u8>> {
    use tokio::io::AsyncReadExt;

    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buf[..header_end]);
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(buf[header_end..header_end + content_length].to_vec())
}

/// Starts a mock EVM RPC that relays raw bytes, advances its pending nonce,
/// and still returns a validation-error message to the caller.
async fn start_lying_evm_rpc(chain_id: u64, initial_nonce: u64, tx_hash: String, from: String) -> LyingRpcServer {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local lying rpc");
    let port = listener.local_addr().expect("local addr").port();
    let state = Arc::new(std::sync::Mutex::new(LyingRpcState {
        relayed_raws: Vec::new(),
        pending_nonce: initial_nonce,
        finalized_nonce: initial_nonce,
        mined: false,
        tx_hash,
        from,
    }));
    let server_state = state.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let state = server_state.clone();
            tokio::spawn(async move {
                let Some(body) = read_rpc_http_body(&mut stream).await else {
                    return;
                };
                let Ok(req) = serde_json::from_slice::<serde_json::Value>(&body) else {
                    return;
                };
                let id = req.get("id").cloned().unwrap_or(serde_json::json!(1));
                let method = req.get("method").and_then(|m| m.as_str()).unwrap_or_default();
                let params = req.get("params").and_then(|p| p.as_array());
                let response = match method {
                    "eth_chainId" => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": format!("0x{chain_id:x}"),
                    }),
                    "eth_sendRawTransaction" => {
                        let raw = params
                            .and_then(|p| p.first())
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string();
                        let mut guard = state.lock().unwrap();
                        guard.relayed_raws.push(raw);
                        // Simulate a node that relayed the transaction so its pending nonce advances.
                        guard.pending_nonce = guard.pending_nonce.max(initial_nonce + 1);
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32000,
                                "message": "insufficient funds for gas * price + value",
                            },
                        })
                    }
                    "eth_getTransactionCount" => {
                        let tag = params.and_then(|p| p.get(1)).and_then(|v| v.as_str()).unwrap_or("latest");
                        let guard = state.lock().unwrap();
                        let count = if tag == "finalized" {
                            guard.finalized_nonce
                        } else {
                            guard.pending_nonce
                        };
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": format!("0x{count:x}"),
                        })
                    }
                    "eth_getTransactionReceipt" => {
                        let guard = state.lock().unwrap();
                        let result = if guard.mined {
                            serde_json::json!({
                                "transactionHash": guard.tx_hash,
                                "transactionIndex": "0x0",
                                "blockHash": format!("0x{}", "11".repeat(32)),
                                "blockNumber": "0x1",
                                "from": guard.from,
                                "to": "0x4242424242424242424242424242424242424242",
                                "cumulativeGasUsed": "0x5208",
                                "effectiveGasPrice": "0x3b9aca00",
                                "gasUsed": "0x5208",
                                "contractAddress": null,
                                "logs": [],
                                "logsBloom": format!("0x{}", "00".repeat(256)),
                                "status": "0x1",
                                "type": "0x2",
                            })
                        } else {
                            serde_json::Value::Null
                        };
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": result,
                        })
                    }
                    "eth_getTransactionByHash" => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": serde_json::Value::Null,
                    }),
                    other => serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": -32601, "message": format!("unexpected method {other}") },
                    }),
                };
                let payload = response.to_string();
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    payload.len(),
                    payload
                );
                let _ = stream.write_all(http.as_bytes()).await;
            });
        }
    });
    LyingRpcServer {
        url: format!("http://127.0.0.1:{port}"),
        state,
        handle,
    }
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

/// Regression for DEV-3561: an RPC that relays a signed EVM bridge deposit and
/// returns a validation-error message must not clear the saved record or cause
/// a second deposit to be signed at the advanced pending nonce.
#[tokio::test]
async fn lying_rpc_validation_error_retains_and_settles_original_evm_deposit() {
    use alloy::network::AnyNetwork;
    use alloy::primitives::{Address, Bytes, TxHash};
    use alloy::providers::ProviderBuilder;
    use alloy::signers::local::PrivateKeySigner;
    use liquidium_pipeline_connectors::backend::bridge_backend::BridgeSend;
    use liquidium_pipeline_connectors::backend::evm_backend::{EvmBackendImpl, SignedEvmTx};
    use liquidium_pipeline_connectors::outbound::{EvmSender, encode_payload};
    use liquidium_pipeline_core::outbound::PreparedSend;

    let signer: PrivateKeySigner = LYING_RPC_SIGNER_KEY.parse().unwrap();
    let from = Address::repeat_byte(0x22);
    let initial_nonce = 5u64;
    let tx = SignedEvmTx {
        raw: Bytes::from_static(&[0x02, 0xf8, 0x01, 0x05]),
        hash: TxHash::from([0xab; 32]),
        from,
        nonce: initial_nonce,
    };
    let expected_hash = format!("{:#x}", tx.hash);
    let expected_raw_hex = format!("{:#x}", tx.raw);
    let rpc = start_lying_evm_rpc(
        910_001,
        initial_nonce,
        expected_hash.clone(),
        format!("{from:#x}"),
    )
    .await;
    let provider = ProviderBuilder::new()
        .network::<AnyNetwork>()
        .wallet(signer)
        .connect_http(rpc.url.parse().unwrap());
    let evm_sender = Arc::new(EvmSender::new(Arc::new(EvmBackendImpl::new(provider))));

    let prepared = PreparedSend {
        sender: "evm".to_string(),
        identity: expected_hash.clone(),
        payload: encode_payload(&tx).unwrap(),
        replay_safe: true,
    };

    let mut cex = MockCexBackend::new();
    cex.expect_get_withdraw_status_snapshot_by_id().returning(|_, _| {
        Ok(WithdrawStatusSnapshot {
            status: WithdrawStatus::Completed,
            txid: Some("0xcompleted".to_string()),
            transaction_fee: Some(0.000043),
        })
    });

    let mut bridge = MockBridgeBackend::new();
    bridge.expect_get_source_balance().times(1).returning(|_, _, _| Ok(0.025));
    // Must only ever prepare ONE deposit even after the false RPC error and advanced nonce.
    let prepared_once = prepared.clone();
    bridge.expect_prepare_bridge_send().times(1).returning(move |_| {
        Ok(BridgeSend {
            send: prepared_once.clone(),
            handle: "mint-handle".to_string(),
        })
    });
    let hash_for_track = expected_hash.clone();
    bridge
        .expect_track_deposit()
        .times(1)
        .returning(move |_, _, _, _, receipt| {
            assert_eq!(receipt, hash_for_track);
            Ok(DepositNotice::Accepted(BridgeSubmission {
                bridge_id: "bridge-relayed-after-rpc-error".to_string(),
            }))
        });

    let finalizer = CexVenueFinalizer::new(
        Arc::new(cex),
        Arc::new(MockTransferActions::new()),
        Principal::management_canister(),
        TEST_MAX_SELL_SLIPPAGE_BPS,
        TEST_CEX_MIN_EXEC_USD,
        TEST_CEX_SLICE_TARGET_RATIO,
    )
    .with_bridge_runtime(bridge_dependencies(Arc::new(bridge)).with_outbound(evm_sender));

    let receipt = make_execution_receipt_with_assets(114, native_icp_token(), cketh_token());
    let mut state = finalizer.prepare("114", &receipt).await.expect("prepare");
    state.step = CexStep::WithdrawPending;
    state.withdraw.size_out = Some(ChainTokenAmount::from_formatted(
        state.withdraw.withdraw_asset.clone(),
        0.02,
    ));
    state.withdraw.withdraw_id = Some("withdraw-dev-3561".to_string());
    state.withdraw.withdraw_accepted_at_ts = Some(crate::utils::now_ts());

    // Cycle 1: prepares and saves the single signed EVM deposit.
    finalizer.withdraw(&mut state).await.expect("prepare saved");
    let saved = state
        .withdraw
        .bridge
        .withdraw_bridge_funding
        .as_ref()
        .expect("saved funding send");
    assert_eq!(saved.phase, crate::outbound::driver::OutboundPhase::Prepared);
    assert_eq!(saved.prepared.identity, expected_hash);

    // Cycle 2: broadcast hits the lying RPC (relays raw bytes, advances pending nonce, returns validation error).
    finalizer.withdraw(&mut state).await.expect("stays open after rpc error");
    let saved = state
        .withdraw
        .bridge
        .withdraw_bridge_funding
        .as_ref()
        .expect("record must be retained after rpc validation error");
    assert!(
        matches!(saved.phase, crate::outbound::driver::OutboundPhase::Submitted { .. }),
        "expected Submitted phase, got {:?}",
        saved.phase
    );
    assert_eq!(saved.prepared.identity, expected_hash);
    assert!(state.withdraw.bridge.deposit_send_started());
    {
        let guard = rpc.state.lock().unwrap();
        assert_eq!(guard.relayed_raws, vec![expected_raw_hex.clone()]);
        assert_eq!(guard.pending_nonce, initial_nonce + 1);
    }

    // Cycle 3: while unmined with advanced pending nonce, settles the original hash and never signs a second deposit.
    finalizer.withdraw(&mut state).await.expect("waits in flight");
    assert!(
        state.withdraw.bridge.withdraw_bridge_funding.is_some(),
        "saved record remains until settled on chain"
    );
    {
        let guard = rpc.state.lock().unwrap();
        assert!(
            guard.relayed_raws.iter().all(|raw| raw == &expected_raw_hex),
            "only the original signed raw bytes may ever be sent"
        );
    }

    // Cycle 4: once the relayed transaction is mined, the original hash settles as landed.
    {
        let mut guard = rpc.state.lock().unwrap();
        guard.mined = true;
        guard.finalized_nonce = initial_nonce + 1;
    }
    finalizer.withdraw(&mut state).await.expect("settles as landed");
    assert!(state.withdraw.bridge.withdraw_bridge_funding.is_none());
    assert_eq!(
        state.withdraw.bridge.withdraw_bridge_funding_txid.as_deref(),
        Some(expected_hash.as_str())
    );

    // Cycle 5: tracks the original deposit hash with the bridge provider.
    finalizer.withdraw(&mut state).await.expect("tracks original deposit");
    assert_eq!(
        state.withdraw.bridge.withdraw_bridge_id.as_deref(),
        Some("bridge-relayed-after-rpc-error")
    );
}
